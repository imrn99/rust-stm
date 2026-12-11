use std::cmp;
use std::fmt::{self, Debug};
use std::marker::PhantomData;
use std::ptr;
#[cfg(feature = "wait-on-retry")]
use std::sync::atomic::{AtomicPtr, AtomicUsize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
#[cfg(feature = "wait-on-retry")]
use std::sync::Weak;

use super::result::StmClosureResult;
#[cfg(feature = "wait-on-retry")]
use super::transaction::control_block::ControlBlock;
use super::Transaction;

const LOCK_BIT: u64 = 1;
/// Reserved locked metadata for `write_atomic` (owner id `0` with lock bit set;
/// real transaction ids start at `1`).
const LOCKED_ATOMIC_WRITE: u64 = LOCK_BIT;
/// Maximum representable 63-bit timestamp.
pub(crate) const MAX_TIMESTAMP: u64 = u64::MAX >> 1;

#[inline]
pub(crate) const fn is_locked(meta: u64) -> bool {
    (meta & LOCK_BIT) != 0
}

#[inline]
pub(crate) const fn timestamp_of(meta: u64) -> u64 {
    meta >> 1
}

#[inline]
pub(crate) const fn make_unlocked(timestamp: u64) -> u64 {
    debug_assert!(timestamp <= MAX_TIMESTAMP);
    timestamp << 1
}

#[inline]
pub(crate) const fn make_locked(tx_id: u64) -> u64 {
    debug_assert!(tx_id != 0 && tx_id <= MAX_TIMESTAMP);
    (tx_id << 1) | LOCK_BIT
}

#[cfg(feature = "wait-on-retry")]
struct WaiterNode {
    control: Weak<ControlBlock>,
    next: *mut WaiterNode,
}

/// Lockless storage and SSER+ metadata for a primitive transactional variable.
///
/// `meta` packs either an unlocked 63-bit version timestamp (`timestamp << 1`)
/// or an active write lock (`(owner_tx_id << 1) | 1`). `value` stores the raw
/// 64-bit representation of the primitive value.
pub struct VarControlBlock {
    #[cfg(feature = "wait-on-retry")]
    waiters: AtomicPtr<WaiterNode>,
    #[cfg(feature = "wait-on-retry")]
    dead_threads: AtomicUsize,
    meta: AtomicU64,
    value: AtomicU64,
}

impl VarControlBlock {
    pub fn new(raw_val: u64) -> Arc<VarControlBlock> {
        Arc::new(VarControlBlock {
            #[cfg(feature = "wait-on-retry")]
            waiters: AtomicPtr::new(ptr::null_mut()),
            #[cfg(feature = "wait-on-retry")]
            dead_threads: AtomicUsize::new(0),
            meta: AtomicU64::new(make_unlocked(0)),
            value: AtomicU64::new(raw_val),
        })
    }

    #[inline]
    pub fn get_address(&self) -> usize {
        ptr::from_ref::<VarControlBlock>(self) as usize
    }

    /// Wait-free invisible read of `(value, timestamp)` using seqlock ordering.
    ///
    /// Returns `None` if a concurrent writer holds the lock or commits while
    /// reading.
    #[inline]
    pub fn load_consistent(&self) -> Option<(u64, u64)> {
        let m1 = self.meta.load(Ordering::Acquire);
        if is_locked(m1) {
            return None;
        }
        let val = self.value.load(Ordering::Relaxed);
        std::sync::atomic::fence(Ordering::Acquire);
        let m2 = self.meta.load(Ordering::Relaxed);
        if m1 != m2 {
            return None;
        }
        Some((val, timestamp_of(m1)))
    }

    #[inline]
    pub fn load_meta_acquire(&self) -> u64 {
        self.meta.load(Ordering::Acquire)
    }

    #[cfg(feature = "wait-on-retry")]
    #[inline]
    pub fn load_meta_seqcst(&self) -> u64 {
        self.meta.load(Ordering::SeqCst)
    }

    /// Wait-free atomic read of the latest committed raw value.
    #[inline]
    pub fn read_atomic(&self) -> u64 {
        self.value.load(Ordering::Acquire)
    }

    /// Atomically updates the variable outside of a transaction and bumps its
    /// timestamp.
    pub fn write_atomic(&self, raw_value: u64) {
        let prev_ts = loop {
            let m = self.meta.load(Ordering::Acquire);
            if is_locked(m) {
                std::hint::spin_loop();
                continue;
            }
            if self
                .meta
                .compare_exchange_weak(m, LOCKED_ATOMIC_WRITE, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break timestamp_of(m);
            }
        };

        let next_ts = prev_ts.checked_add(1).expect("SSER+ timestamp overflow");
        assert!(next_ts <= MAX_TIMESTAMP, "SSER+ timestamp overflow");

        std::sync::atomic::fence(Ordering::Release);
        self.value.store(raw_value, Ordering::Relaxed);
        self.meta.store(make_unlocked(next_ts), Ordering::Release);

        #[cfg(feature = "wait-on-retry")]
        self.wake_all();
    }

    /// Attempts to acquire the write lock for `tx_id`, returning the previous
    /// unlocked timestamp on success.
    #[inline]
    pub fn try_acquire(&self, tx_id: u64) -> Option<u64> {
        let m = self.meta.load(Ordering::Acquire);
        if is_locked(m) {
            return None;
        }
        self.meta
            .compare_exchange(m, make_locked(tx_id), Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(timestamp_of)
    }

    /// Restores `meta` to its previous unlocked timestamp if still owned by `tx_id`.
    #[inline]
    pub fn unlock_restore(&self, tx_id: u64, prev_timestamp: u64) {
        let _ = self.meta.compare_exchange(
            make_locked(tx_id),
            make_unlocked(prev_timestamp),
            Ordering::Release,
            Ordering::Relaxed,
        );
    }

    /// Publishes `raw_value` and atomically releases the lock with `commit_timestamp`.
    ///
    /// Caller must have issued a `Release` fence after lock acquisition and before
    /// storing commit values so concurrent seqlock readers observe the lock or
    /// the new timestamp.
    #[inline]
    pub fn commit_store(&self, raw_value: u64, commit_timestamp: u64) {
        self.value.store(raw_value, Ordering::Relaxed);
        self.meta
            .store(make_unlocked(commit_timestamp), Ordering::Release);
    }

    #[cfg(feature = "wait-on-retry")]
    fn push_waiter_node(&self, node: Box<WaiterNode>) {
        let raw = Box::into_raw(node);
        let mut head = self.waiters.load(Ordering::Acquire);
        loop {
            // SAFETY: `raw` is exclusively owned by this thread until CAS succeeds.
            unsafe {
                (*raw).next = head;
            }
            match self
                .waiters
                .compare_exchange_weak(head, raw, Ordering::SeqCst, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(actual) => head = actual,
            }
        }
    }

    #[cfg(feature = "wait-on-retry")]
    pub fn wake_all(&self) {
        std::sync::atomic::fence(Ordering::SeqCst);
        self.wake_all_after_fence();
    }

    /// Drains and notifies all waiting threads assuming the caller already issued
    /// a `SeqCst` fence after updating `meta`.
    #[cfg(feature = "wait-on-retry")]
    pub fn wake_all_after_fence(&self) {
        if self.waiters.load(Ordering::Relaxed).is_null() {
            return;
        }

        let mut head = self.waiters.swap(ptr::null_mut(), Ordering::AcqRel);
        while !head.is_null() {
            // SAFETY: `swap(null)` grants exclusive ownership of the detached list.
            let node = unsafe { Box::from_raw(head) };
            head = node.next;
            if let Some(ctrl) = node.control.upgrade() {
                ctrl.set_changed();
            }
        }
    }

    #[cfg(feature = "wait-on-retry")]
    pub fn wait(&self, thread: &Arc<ControlBlock>) {
        self.push_waiter_node(Box::new(WaiterNode {
            control: Arc::downgrade(thread),
            next: ptr::null_mut(),
        }));
    }

    #[cfg(feature = "wait-on-retry")]
    pub fn set_dead(&self) {
        let deads = self.dead_threads.fetch_add(1, Ordering::Relaxed);

        if deads >= 64 {
            self.dead_threads.store(0, Ordering::Relaxed);
            let meta_before = self.meta.load(Ordering::Acquire);
            let mut head = self.waiters.swap(ptr::null_mut(), Ordering::AcqRel);
            while !head.is_null() {
                // SAFETY: `swap(null)` grants exclusive ownership of the detached list.
                let node = unsafe { Box::from_raw(head) };
                head = node.next;
                if node.control.strong_count() > 0 {
                    self.push_waiter_node(node);
                }
            }
            if self.meta.load(Ordering::Acquire) != meta_before {
                self.wake_all();
            }
        }
    }
}

#[cfg(feature = "wait-on-retry")]
impl Drop for VarControlBlock {
    fn drop(&mut self) {
        let mut head = *self.waiters.get_mut();
        while !head.is_null() {
            // SAFETY: `&mut self` guarantees exclusive ownership of every remaining node.
            let node = unsafe { Box::from_raw(head) };
            head = node.next;
        }
    }
}

impl PartialEq for VarControlBlock {
    fn eq(&self, other: &Self) -> bool {
        self.get_address() == other.get_address()
    }
}

impl Eq for VarControlBlock {}

impl Ord for VarControlBlock {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        self.get_address().cmp(&other.get_address())
    }
}

impl PartialOrd for VarControlBlock {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

pub(crate) mod sealed {
    use super::{Arc, VarControlBlock};

    pub trait Sealed {
        type RawValue: Copy;

        fn control_block(&self) -> &Arc<VarControlBlock>;
        fn encode(val: Self::RawValue) -> u64;
        fn decode(raw: u64) -> Self::RawValue;
    }
}

/// Sealed trait implemented by all primitive transactional variable types in `sserp-stm`.
///
/// This enables [`Transaction::read`], [`Transaction::write`], [`Transaction::modify`],
/// and [`Transaction::exchange`] to operate uniformly across heterogeneous primitive types
/// without boxing or dynamic dispatch.
pub trait TransactionalVar: sealed::Sealed<RawValue = Self::Value> {
    /// The primitive value type stored in this transactional variable.
    type Value: Copy;
}

macro_rules! define_primitive_tvar {
    (
        $(#[$meta:meta])*
        $name:ident,
        $ty:ty,
        $default:expr,
        encode: |$enc_val:ident| $encode:expr,
        decode: |$dec_raw:ident| $decode:expr
    ) => {
        $(#[$meta])*
        #[derive(Clone)]
        pub struct $name {
            control_block: Arc<VarControlBlock>,
        }

        impl $name {
            /// Creates a new transactional variable initialized with `val`.
            #[inline]
            pub fn new(val: $ty) -> Self {
                Self {
                    control_block: VarControlBlock::new(<Self as sealed::Sealed>::encode(val)),
                }
            }

            /// Reads the current value atomically without starting a transaction.
            #[inline]
            pub fn read_atomic(&self) -> $ty {
                <Self as sealed::Sealed>::decode(self.control_block.read_atomic())
            }

            /// Writes a new value atomically without starting a transaction.
            #[inline]
            pub fn write_atomic(&self, value: $ty) {
                self.control_block
                    .write_atomic(<Self as sealed::Sealed>::encode(value));
            }

            /// Reads the value within `transaction`.
            #[inline]
            pub fn read(&self, transaction: &mut Transaction) -> StmClosureResult<$ty> {
                transaction.read(self)
            }

            /// Buffers a write to this variable within `transaction`.
            #[inline]
            pub fn write(&self, transaction: &mut Transaction, value: $ty) -> StmClosureResult<()> {
                transaction.write(self, value)
            }

            /// Modifies the variable in place within `transaction`.
            #[inline]
            pub fn modify<F>(&self, transaction: &mut Transaction, f: F) -> StmClosureResult<()>
            where
                F: FnOnce($ty) -> $ty,
            {
                transaction.modify(self, f)
            }

            /// Replaces the variable's value within `transaction`, returning the previous value.
            #[inline]
            pub fn exchange(
                &self,
                transaction: &mut Transaction,
                value: $ty,
            ) -> StmClosureResult<$ty> {
                transaction.exchange(self, value)
            }

            /// Returns `true` if `this` and `other` point to the same underlying variable.
            #[inline]
            pub fn ref_eq(this: &Self, other: &Self) -> bool {
                Arc::ptr_eq(&this.control_block, &other.control_block)
            }
        }

        impl Default for $name {
            #[inline]
            fn default() -> Self {
                Self::new($default)
            }
        }

        impl Debug for $name {
            #[inline(never)]
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($name))
                    .field("value", &self.read_atomic())
                    .finish()
            }
        }

        impl sealed::Sealed for $name {
            type RawValue = $ty;

            #[inline]
            fn control_block(&self) -> &Arc<VarControlBlock> {
                &self.control_block
            }

            #[inline]
            fn encode($enc_val: $ty) -> u64 {
                $encode
            }

            #[inline]
            #[allow(clippy::cast_possible_truncation)]
            fn decode($dec_raw: u64) -> $ty {
                $decode
            }
        }

        impl TransactionalVar for $name {
            type Value = $ty;
        }
    };
}

define_primitive_tvar!(
    /// A lockless transactional `bool` variable.
    TBool,
    bool,
    false,
    encode: |v| u64::from(v),
    decode: |r| r != 0
);

define_primitive_tvar!(
    /// A lockless transactional `i8` variable.
    TI8,
    i8,
    0,
    encode: |v| u64::from(v.cast_unsigned()),
    decode: |r| (r as u8).cast_signed()
);

define_primitive_tvar!(
    /// A lockless transactional `u8` variable.
    TU8,
    u8,
    0,
    encode: |v| u64::from(v),
    decode: |r| r as u8
);

define_primitive_tvar!(
    /// A lockless transactional `i16` variable.
    TI16,
    i16,
    0,
    encode: |v| u64::from(v.cast_unsigned()),
    decode: |r| (r as u16).cast_signed()
);

define_primitive_tvar!(
    /// A lockless transactional `u16` variable.
    TU16,
    u16,
    0,
    encode: |v| u64::from(v),
    decode: |r| r as u16
);

define_primitive_tvar!(
    /// A lockless transactional `i32` variable.
    TI32,
    i32,
    0,
    encode: |v| u64::from(v.cast_unsigned()),
    decode: |r| (r as u32).cast_signed()
);

define_primitive_tvar!(
    /// A lockless transactional `u32` variable.
    TU32,
    u32,
    0,
    encode: |v| u64::from(v),
    decode: |r| r as u32
);

define_primitive_tvar!(
    /// A lockless transactional `i64` variable.
    TI64,
    i64,
    0,
    encode: |v| v.cast_unsigned(),
    decode: |r| r.cast_signed()
);

define_primitive_tvar!(
    /// A lockless transactional `u64` variable.
    TU64,
    u64,
    0,
    encode: |v| v,
    decode: |r| r
);

const _: () = assert!(size_of::<usize>() <= size_of::<u64>());

define_primitive_tvar!(
    /// A lockless transactional `isize` variable.
    TIsize,
    isize,
    0,
    encode: |v| v.cast_unsigned() as u64,
    decode: |r| (r as usize).cast_signed()
);

define_primitive_tvar!(
    /// A lockless transactional `usize` variable.
    TUsize,
    usize,
    0,
    encode: |v| v as u64,
    decode: |r| r as usize
);

define_primitive_tvar!(
    /// A lockless transactional `f32` variable.
    TF32,
    f32,
    0.0,
    encode: |v| u64::from(v.to_bits()),
    decode: |r| f32::from_bits(r as u32)
);

define_primitive_tvar!(
    /// A lockless transactional `f64` variable.
    TF64,
    f64,
    0.0,
    encode: |v| v.to_bits(),
    decode: |r| f64::from_bits(r)
);

define_primitive_tvar!(
    /// A lockless transactional `char` variable.
    TChar,
    char,
    '\0',
    encode: |v| u64::from(u32::from(v)),
    decode: |r| char::from_u32(r as u32).expect("invalid char payload in TChar")
);

/// A lockless transactional raw pointer (`*mut T`) variable, analogous to
/// [`std::sync::atomic::AtomicPtr`].
pub struct TPtr<T> {
    control_block: Arc<VarControlBlock>,
    _marker: PhantomData<*mut T>,
}

// SAFETY: Mirrors `std::sync::atomic::AtomicPtr<T>`: `TPtr<T>` only stores and
// loads pointer addresses atomically and never dereferences the pointee.
unsafe impl<T> Send for TPtr<T> {}
// SAFETY: Mirrors `std::sync::atomic::AtomicPtr<T>`: all shared accesses go
// through atomic operations on `VarControlBlock`.
unsafe impl<T> Sync for TPtr<T> {}

impl<T> Clone for TPtr<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            control_block: Arc::clone(&self.control_block),
            _marker: PhantomData,
        }
    }
}

impl<T> TPtr<T> {
    /// Creates a new transactional pointer initialized with `ptr`.
    #[inline]
    pub fn new(ptr: *mut T) -> Self {
        Self {
            control_block: VarControlBlock::new(<Self as sealed::Sealed>::encode(ptr)),
            _marker: PhantomData,
        }
    }

    /// Reads the pointer atomically without starting a transaction.
    #[inline]
    pub fn read_atomic(&self) -> *mut T {
        <Self as sealed::Sealed>::decode(self.control_block.read_atomic())
    }

    /// Writes a new pointer atomically without starting a transaction.
    #[inline]
    pub fn write_atomic(&self, value: *mut T) {
        self.control_block
            .write_atomic(<Self as sealed::Sealed>::encode(value));
    }

    /// Reads the pointer within `transaction`.
    #[inline]
    pub fn read(&self, transaction: &mut Transaction) -> StmClosureResult<*mut T> {
        transaction.read(self)
    }

    /// Buffers a pointer write within `transaction`.
    #[inline]
    pub fn write(&self, transaction: &mut Transaction, value: *mut T) -> StmClosureResult<()> {
        transaction.write(self, value)
    }

    /// Modifies the pointer in place within `transaction`.
    #[inline]
    pub fn modify<F>(&self, transaction: &mut Transaction, f: F) -> StmClosureResult<()>
    where
        F: FnOnce(*mut T) -> *mut T,
    {
        transaction.modify(self, f)
    }

    /// Replaces the pointer within `transaction`, returning the previous pointer.
    #[inline]
    pub fn exchange(
        &self,
        transaction: &mut Transaction,
        value: *mut T,
    ) -> StmClosureResult<*mut T> {
        transaction.exchange(self, value)
    }

    /// Returns `true` if `this` and `other` point to the same underlying variable.
    #[inline]
    pub fn ref_eq(this: &Self, other: &Self) -> bool {
        Arc::ptr_eq(&this.control_block, &other.control_block)
    }
}

impl<T> Default for TPtr<T> {
    #[inline]
    fn default() -> Self {
        Self::new(ptr::null_mut())
    }
}

impl<T> Debug for TPtr<T> {
    #[inline(never)]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TPtr")
            .field("value", &self.read_atomic())
            .finish()
    }
}

impl<T> sealed::Sealed for TPtr<T> {
    type RawValue = *mut T;

    #[inline]
    fn control_block(&self) -> &Arc<VarControlBlock> {
        &self.control_block
    }

    #[inline]
    fn encode(val: *mut T) -> u64 {
        val.expose_provenance() as u64
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    fn decode(raw: u64) -> *mut T {
        ptr::with_exposed_provenance_mut(raw as usize)
    }
}

impl<T> TransactionalVar for TPtr<T> {
    type Value = *mut T;
}
