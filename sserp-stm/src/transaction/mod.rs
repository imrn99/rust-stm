#[cfg(feature = "wait-on-retry")]
pub mod control_block;

use std::cell::Cell;
use std::collections::{btree_map::Entry, BTreeMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::result::{StmClosureResult, StmError};
use crate::tvar::{is_locked, timestamp_of, TransactionalVar, VarControlBlock, MAX_TIMESTAMP};
use crate::{TransactionClosureResult, TransactionError, TransactionResult};

#[cfg(feature = "wait-on-retry")]
use control_block::ControlBlock;

static NEXT_TRANSACTION_ID: AtomicU64 = AtomicU64::new(1);

thread_local!(static TRANSACTION_RUNNING: Cell<bool> = const { Cell::new(false) });

struct TransactionGuard;

impl TransactionGuard {
    pub fn new() -> TransactionGuard {
        TRANSACTION_RUNNING.with(|t| {
            assert!(!t.get(), "STM: Nested Transaction");
            t.set(true);
        });
        TransactionGuard
    }
}

impl Drop for TransactionGuard {
    fn drop(&mut self) {
        TRANSACTION_RUNNING.with(|t| {
            t.set(false);
        });
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionControl {
    Retry,
    Abort,
}

#[cfg(feature = "profiling")]
#[derive(Debug, Default)]
pub struct TransactionTallies {
    pub n_attempts: std::sync::atomic::AtomicUsize,
    pub n_retry: std::sync::atomic::AtomicUsize,
    pub n_error: std::sync::atomic::AtomicUsize,
    pub n_read: std::sync::atomic::AtomicUsize,
    pub n_redundant_read: std::sync::atomic::AtomicUsize,
    pub n_read_after_write: std::sync::atomic::AtomicUsize,
    pub n_write: std::sync::atomic::AtomicUsize,
}

#[cfg(feature = "profiling")]
impl std::ops::AddAssign for TransactionTallies {
    fn add_assign(&mut self, rhs: Self) {
        self.n_attempts
            .fetch_add(rhs.n_attempts.load(Ordering::Relaxed), Ordering::Relaxed);
        self.n_retry
            .fetch_add(rhs.n_retry.load(Ordering::Relaxed), Ordering::Relaxed);
        self.n_error
            .fetch_add(rhs.n_error.load(Ordering::Relaxed), Ordering::Relaxed);
        self.n_read
            .fetch_add(rhs.n_read.load(Ordering::Relaxed), Ordering::Relaxed);
        self.n_redundant_read.fetch_add(
            rhs.n_redundant_read.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.n_read_after_write.fetch_add(
            rhs.n_read_after_write.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.n_write
            .fetch_add(rhs.n_write.load(Ordering::Relaxed), Ordering::Relaxed);
    }
}

#[cfg(feature = "profiling")]
impl std::iter::Sum for TransactionTallies {
    fn sum<I: Iterator<Item = Self>>(iter: I) -> Self {
        iter.fold(Self::default(), |mut acc, t| {
            acc += t;
            acc
        })
    }
}

#[derive(Clone, Copy)]
struct ReadEntry {
    timestamp: u64,
    obsolete: bool,
}

#[derive(Clone, Copy)]
struct WriteEntry {
    value: u64,
    prev_timestamp: u64,
}

type ReadSet = BTreeMap<Arc<VarControlBlock>, ReadEntry>;
type WriteSet = BTreeMap<Arc<VarControlBlock>, WriteEntry>;

pub struct Transaction {
    id: u64,
    clock: u64,
    reads: ReadSet,
    writes: WriteSet,
    #[cfg(feature = "profiling")]
    tallies: TransactionTallies,
}

impl Default for Transaction {
    fn default() -> Self {
        let id = NEXT_TRANSACTION_ID.fetch_add(1, Ordering::Relaxed);
        assert!(
            id != 0 && id <= MAX_TIMESTAMP,
            "SSER+ transaction id overflow"
        );
        Self {
            id,
            clock: 0,
            reads: ReadSet::default(),
            writes: WriteSet::default(),
            #[cfg(feature = "profiling")]
            tallies: TransactionTallies::default(),
        }
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        self.release_writes();
    }
}

impl Transaction {
    pub fn with<T, F>(f: F) -> T
    where
        F: Fn(&mut Transaction) -> StmClosureResult<T>,
    {
        match Transaction::with_control(|_| TransactionControl::Retry, f) {
            Some(t) => t,
            None => unreachable!(),
        }
    }

    pub fn with_control<T, F, C>(mut control: C, f: F) -> Option<T>
    where
        F: Fn(&mut Transaction) -> StmClosureResult<T>,
        C: FnMut(StmError) -> TransactionControl,
    {
        let _guard = TransactionGuard::new();
        let mut transaction = Transaction::default();

        loop {
            match f(&mut transaction) {
                Ok(t) => {
                    if transaction.commit() {
                        return Some(t);
                    }
                }
                Err(e) => {
                    if let TransactionControl::Abort = control(e) {
                        transaction.clear();
                        return None;
                    }

                    // Release write locks before potentially sleeping in `wait_for_change`
                    // so concurrent writers are never deadlocked by a parked transaction.
                    transaction.release_writes();

                    #[cfg(feature = "wait-on-retry")]
                    if let StmError::Retry = e {
                        transaction.wait_for_change();
                    }
                }
            }

            transaction.clear();
        }
    }

    pub fn with_err<T, F, E>(f: F) -> Result<T, E>
    where
        F: Fn(&mut Transaction) -> TransactionClosureResult<T, E>,
    {
        let _guard = TransactionGuard::new();
        let mut transaction = Transaction::default();

        loop {
            match f(&mut transaction) {
                Ok(t) => {
                    if transaction.commit() {
                        return Ok(t);
                    }
                }
                Err(e) => match e {
                    TransactionError::Abort(err) => {
                        transaction.clear();
                        return Err(err);
                    }
                    TransactionError::Stm(err) => {
                        transaction.release_writes();

                        #[cfg(feature = "wait-on-retry")]
                        if let StmError::Retry = err {
                            transaction.wait_for_change();
                        }
                        #[cfg(not(feature = "wait-on-retry"))]
                        let _ = err;
                    }
                },
            }

            transaction.clear();
        }
    }

    pub fn with_control_and_err<T, F, C, E>(mut control: C, f: F) -> TransactionResult<T, E>
    where
        F: Fn(&mut Transaction) -> TransactionClosureResult<T, E>,
        C: FnMut(StmError) -> TransactionControl,
    {
        let _guard = TransactionGuard::new();
        let mut transaction = Transaction::default();

        loop {
            match f(&mut transaction) {
                Ok(t) => {
                    if transaction.commit() {
                        return TransactionResult::Validated(t);
                    }
                }
                Err(e) => match e {
                    TransactionError::Abort(err) => {
                        transaction.clear();
                        return TransactionResult::Cancelled(err);
                    }
                    TransactionError::Stm(err) => {
                        if let TransactionControl::Abort = control(err) {
                            transaction.clear();
                            return TransactionResult::Abandoned;
                        }

                        transaction.release_writes();

                        #[cfg(feature = "wait-on-retry")]
                        if let StmError::Retry = err {
                            transaction.wait_for_change();
                        }
                    }
                },
            }

            transaction.clear();
        }
    }

    #[cfg(feature = "profiling")]
    pub fn profile_with<T, F>(f: F) -> (T, TransactionTallies)
    where
        F: Fn(&mut Transaction) -> StmClosureResult<T>,
    {
        match Transaction::profile_with_control(|_| TransactionControl::Retry, f) {
            (Some(t), tallies) => (t, tallies),
            (None, _) => unreachable!(),
        }
    }

    #[cfg(feature = "profiling")]
    pub fn profile_with_control<T, F, C>(mut control: C, f: F) -> (Option<T>, TransactionTallies)
    where
        F: Fn(&mut Transaction) -> StmClosureResult<T>,
        C: FnMut(StmError) -> TransactionControl,
    {
        let _guard = TransactionGuard::new();
        let mut transaction = Transaction::default();

        loop {
            transaction
                .tallies
                .n_attempts
                .fetch_add(1, Ordering::Relaxed);
            match f(&mut transaction) {
                Ok(t) => {
                    if transaction.commit() {
                        return (Some(t), transaction.finish_tallies());
                    }
                }
                Err(e) => {
                    transaction.tally_error(e);
                    if let TransactionControl::Abort = control(e) {
                        transaction.clear();
                        return (None, transaction.finish_tallies());
                    }

                    transaction.release_writes();

                    #[cfg(feature = "wait-on-retry")]
                    if let StmError::Retry = e {
                        transaction.wait_for_change();
                    }
                }
            }

            transaction.clear();
        }
    }

    #[cfg(feature = "profiling")]
    pub fn profile_with_err<T, F, E>(f: F) -> (Result<T, E>, TransactionTallies)
    where
        F: Fn(&mut Transaction) -> TransactionClosureResult<T, E>,
    {
        let _guard = TransactionGuard::new();
        let mut transaction = Transaction::default();

        loop {
            transaction
                .tallies
                .n_attempts
                .fetch_add(1, Ordering::Relaxed);
            match f(&mut transaction) {
                Ok(t) => {
                    if transaction.commit() {
                        return (Ok(t), transaction.finish_tallies());
                    }
                }
                Err(e) => match e {
                    TransactionError::Abort(err) => {
                        transaction.clear();
                        return (Err(err), transaction.finish_tallies());
                    }
                    TransactionError::Stm(err) => {
                        transaction.tally_error(err);
                        transaction.release_writes();

                        #[cfg(feature = "wait-on-retry")]
                        if let StmError::Retry = err {
                            transaction.wait_for_change();
                        }
                    }
                },
            }

            transaction.clear();
        }
    }

    #[cfg(feature = "profiling")]
    pub fn profile_with_control_and_err<T, F, C, E>(
        mut control: C,
        f: F,
    ) -> (TransactionResult<T, E>, TransactionTallies)
    where
        F: Fn(&mut Transaction) -> TransactionClosureResult<T, E>,
        C: FnMut(StmError) -> TransactionControl,
    {
        let _guard = TransactionGuard::new();
        let mut transaction = Transaction::default();

        loop {
            transaction
                .tallies
                .n_attempts
                .fetch_add(1, Ordering::Relaxed);
            match f(&mut transaction) {
                Ok(t) => {
                    if transaction.commit() {
                        return (
                            TransactionResult::Validated(t),
                            transaction.finish_tallies(),
                        );
                    }
                }
                Err(e) => match e {
                    TransactionError::Abort(err) => {
                        transaction.clear();
                        return (
                            TransactionResult::Cancelled(err),
                            transaction.finish_tallies(),
                        );
                    }
                    TransactionError::Stm(err) => {
                        transaction.tally_error(err);
                        if let TransactionControl::Abort = control(err) {
                            transaction.clear();
                            return (TransactionResult::Abandoned, transaction.finish_tallies());
                        }

                        transaction.release_writes();

                        #[cfg(feature = "wait-on-retry")]
                        if let StmError::Retry = err {
                            transaction.wait_for_change();
                        }
                    }
                },
            }

            transaction.clear();
        }
    }
}

impl Transaction {
    pub fn read<V: TransactionalVar>(&mut self, var: &V) -> StmClosureResult<V::Value> {
        #[cfg(feature = "profiling")]
        self.tallies.n_read.fetch_add(1, Ordering::Relaxed);

        let ctrl = var.control_block();
        if let Some(write) = self.writes.get(ctrl) {
            #[cfg(feature = "profiling")]
            self.tallies
                .n_read_after_write
                .fetch_add(1, Ordering::Relaxed);
            return Ok(V::decode(write.value));
        }

        let Some((raw_value, timestamp)) = ctrl.load_consistent() else {
            return Err(StmError::Failure);
        };

        if let Some(read) = self.reads.get(ctrl) {
            #[cfg(feature = "profiling")]
            self.tallies
                .n_redundant_read
                .fetch_add(1, Ordering::Relaxed);
            if !read.obsolete && read.timestamp != timestamp {
                return Err(StmError::Failure);
            }
        }

        if timestamp > self.clock && !self.extend(timestamp) {
            return Err(StmError::Failure);
        }

        if let Some(read) = self.reads.get_mut(ctrl) {
            read.timestamp = timestamp;
            read.obsolete = false;
        } else {
            self.reads.insert(
                Arc::clone(ctrl),
                ReadEntry {
                    timestamp,
                    obsolete: false,
                },
            );
        }

        Ok(V::decode(raw_value))
    }

    pub fn write<V: TransactionalVar>(&mut self, var: &V, value: V::Value) -> StmClosureResult<()> {
        #[cfg(feature = "profiling")]
        self.tallies.n_write.fetch_add(1, Ordering::Relaxed);

        let raw_value = V::encode(value);
        let ctrl = var.control_block();

        if let Some(write) = self.writes.get_mut(ctrl) {
            write.value = raw_value;
            return Ok(());
        }

        let Some(prev_timestamp) = ctrl.try_acquire(self.id) else {
            return Err(StmError::Failure);
        };

        if let Some(read) = self.reads.get(ctrl) {
            if !read.obsolete && read.timestamp != prev_timestamp {
                ctrl.unlock_restore(self.id, prev_timestamp);
                return Err(StmError::Failure);
            }
        }

        if prev_timestamp > self.clock && !self.extend(prev_timestamp) {
            ctrl.unlock_restore(self.id, prev_timestamp);
            return Err(StmError::Failure);
        }

        self.writes.insert(
            Arc::clone(ctrl),
            WriteEntry {
                value: raw_value,
                prev_timestamp,
            },
        );
        Ok(())
    }

    pub fn modify<V: TransactionalVar, F>(&mut self, var: &V, f: F) -> StmClosureResult<()>
    where
        F: FnOnce(V::Value) -> V::Value,
    {
        let value = self.read(var)?;
        self.write(var, f(value))
    }

    pub fn exchange<V: TransactionalVar>(
        &mut self,
        var: &V,
        value: V::Value,
    ) -> StmClosureResult<V::Value> {
        let old = self.read(var)?;
        self.write(var, value)?;
        Ok(old)
    }

    pub fn or<T, F1, F2>(&mut self, first: F1, second: F2) -> StmClosureResult<T>
    where
        F1: Fn(&mut Transaction) -> StmClosureResult<T>,
        F2: Fn(&mut Transaction) -> StmClosureResult<T>,
    {
        let reads_before = self.reads.clone();
        let writes_before = self.writes.clone();

        match first(self) {
            Err(StmError::Retry) => {
                let first_reads = std::mem::replace(&mut self.reads, reads_before);
                let first_writes = std::mem::replace(&mut self.writes, writes_before);

                // Only release locks acquired inside `first`; preserve locks already held
                // in `writes_before`.
                for (ctrl, write) in first_writes {
                    if !self.writes.contains_key(&ctrl) {
                        ctrl.unlock_restore(self.id, write.prev_timestamp);
                    }
                }

                let second_result = second(self);
                if !matches!(second_result, Err(StmError::Failure)) {
                    self.combine_obsolete(first_reads);
                }
                second_result
            }
            x => x,
        }
    }
}

impl Transaction {
    fn extend(&mut self, timestamp: u64) -> bool {
        for (ctrl, read) in &self.reads {
            if read.obsolete {
                continue;
            }

            if let Some(write) = self.writes.get(ctrl) {
                if write.prev_timestamp != read.timestamp {
                    return false;
                }
            } else {
                let meta = ctrl.load_meta_acquire();
                if is_locked(meta) || timestamp_of(meta) != read.timestamp {
                    return false;
                }
            }
        }

        self.clock = self.clock.max(timestamp);
        true
    }

    fn combine_obsolete(&mut self, reads: ReadSet) {
        for (ctrl, mut read) in reads {
            read.obsolete = true;
            match self.reads.entry(ctrl) {
                Entry::Vacant(entry) => {
                    entry.insert(read);
                }
                Entry::Occupied(_) => {}
            }
        }
    }

    fn clear(&mut self) {
        self.release_writes();
        self.reads.clear();
        self.clock = 0;
    }

    fn release_writes(&mut self) {
        let writes = std::mem::take(&mut self.writes);
        for (ctrl, write) in writes {
            ctrl.unlock_restore(self.id, write.prev_timestamp);
        }
    }

    #[cfg(feature = "wait-on-retry")]
    fn wait_for_change(&mut self) {
        let ctrl = Arc::new(ControlBlock::new());
        let mut observed = Vec::with_capacity(self.reads.len());
        let mut blocking = true;

        for (var, read) in &self.reads {
            var.wait(&ctrl);
            let meta = var.load_meta_seqcst();
            observed.push(Arc::clone(var));
            if is_locked(meta) || timestamp_of(meta) != read.timestamp {
                blocking = false;
            }
        }

        if blocking {
            ctrl.wait();
        }

        for var in &observed {
            var.set_dead();
        }
    }

    pub(crate) fn commit(&mut self) -> bool {
        if !self.extend(self.clock) {
            self.release_writes();
            return false;
        }

        if !self.writes.is_empty() {
            let commit_timestamp = self.clock.checked_add(1).expect("SSER+ timestamp overflow");
            assert!(
                commit_timestamp <= MAX_TIMESTAMP,
                "SSER+ timestamp overflow"
            );
            self.clock = commit_timestamp;

            let writes = std::mem::take(&mut self.writes);

            // Release fence orders prior lock acquisitions before the relaxed value stores
            // so concurrent seqlock readers cannot observe a new value with an old meta.
            std::sync::atomic::fence(Ordering::Release);

            for (ctrl, write) in &writes {
                ctrl.commit_store(write.value, commit_timestamp);
            }

            #[cfg(feature = "wait-on-retry")]
            {
                std::sync::atomic::fence(Ordering::SeqCst);
                for ctrl in writes.keys() {
                    ctrl.wake_all_after_fence();
                }
            }
        }

        self.reads.clear();
        true
    }

    #[cfg(feature = "profiling")]
    fn tally_error(&self, err: StmError) {
        match err {
            StmError::Failure => {
                self.tallies.n_error.fetch_add(1, Ordering::Relaxed);
            }
            StmError::Retry => {
                self.tallies.n_retry.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    #[cfg(feature = "profiling")]
    fn finish_tallies(&self) -> TransactionTallies {
        let tallies = TransactionTallies::default();
        tallies.n_attempts.store(
            self.tallies.n_attempts.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        tallies.n_retry.store(
            self.tallies.n_retry.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        tallies.n_error.store(
            self.tallies.n_error.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        tallies.n_read.store(
            self.tallies.n_read.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        tallies.n_redundant_read.store(
            self.tallies.n_redundant_read.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        tallies.n_read_after_write.store(
            self.tallies.n_read_after_write.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        tallies.n_write.store(
            self.tallies.n_write.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        tallies
    }
}
