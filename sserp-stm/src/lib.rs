//! # sserp-stm
//!
//! `sserp-stm` is a lockless Rust implementation of
//! [software transactional memory](https://en.wikipedia.org/wiki/Software_transactional_memory)
//! using the SSER+ algorithm from
//! [Boosting Transactional Memory with Stricter Serializability](https://doi.org/10.1007/978-3-319-92408-3_11)
//! by Sutra, Marlier, Schiavoni, and Trahay.
//!
//! ## Primitive Transactional Variables
//!
//! Analogous to [`std::sync::atomic`], `sserp-stm` provides dedicated lockless transactional
//! types for Rust primitives rather than a boxed generic `TVar<T>`:
//!
//! - [`TBool`]
//! - [`TI8`], [`TU8`], [`TI16`], [`TU16`], [`TI32`], [`TU32`], [`TI64`], [`TU64`],
//!   [`TIsize`], [`TUsize`]
//! - [`TF32`], [`TF64`], [`TChar`]
//! - [`TPtr<T>`]
//!
//! All primitive payloads are stored inline as raw 64-bit atomic values alongside a 64-bit
//! atomic `(timestamp | owner, lock_bit)` metadata word—requiring no locks, no `Arc<dyn Any>`,
//! and no heap allocations per read or write.
//!
//! ## STM
//!
//! Users who wish to familiarize themselves with the mechanism can skim through the following
//! documents:
//!
//! - Dedicated STM chapter of [_Real World Haskell_](https://wiki.haskell.org/Real_World_Haskell) for
//!   a quick intuitive introduction
//! - [_Software Transactional Memory_, Shavit et al., 1997](https://doi.org/10.1007/s004460050028)
//! - [_On the correctness of transactional memory_, Guerraoui et al., 2008](https://dl.acm.org/doi/10.1145/1345206.1345233)
//!
//! With locks, the sequential composition of two threadsafe actions is no longer
//! threadsafe because other threads may interfere between those actions. Applying a
//! third lock to protect both may lead to common sources of errors like deadlocks
//! or race conditions.
//!
//! Unlike locks, software transactional memory is composable. It is typically
//! implemented by writing all read and write operations in a log. When the action
//! has finished and all accessed transactional variables are consistent, the writes
//! are committed as a single atomic operation. Otherwise the computation repeats.
//! This may lead to starvation, but avoids common sources of bugs.
//!
//! Panicking within STM does not poison the transactional variables. STM ensures
//! consistency by never committing on panic.
//!
//! ## Features
//!
//! This crate exposes features that can tweak implementation behavior:
//!
//! - `wait-on-retry` - enabled by default. If `retry` is called explicitly in a
//!   transaction, the thread waits for one of the variables read in the initial
//!   transaction to change before attempting the computation again.
//! - `hash-registers` - NOT YET IMPLEMENTED
//!
//! Only `wait-on-retry` is enabled by default.
//!
//! Two additional features are provided for instrumentation:
//!
//! - `profiling` - add event counters to transactions and expose
//!   `profile_atomically` / `profile_atomically_with_err`.
//! - `bench` - expose manual transaction initialization and commit helpers used by
//!   the repository's benchmarks.
//!
//!
//! ## Usage
//!
//! You should only use the functions that are safe to use.
//!
//! Do not have side effects except for the atomic variables from this library.
//! Especially a mutex or other blocking mechanisms inside software transactional
//! memory is dangerous.
//!
//! You can run the top-level atomic operation by calling `atomically`.
//!
//! ```rust
//! use sserp_stm::atomically;
//!
//! atomically(|_tx| {
//!     // some action
//!     // return value as `Result`, for example
//!     Ok(42)
//! });
//! ```
//!
//! Calls to `atomically` should not be nested.
//!
//! For running an atomic operation inside of another, pass a mutable reference to a
//! `Transaction` and use `?` on the result. You should not handle the error
//! yourself, because it breaks consistency.
//!
//! ```rust
//! use sserp_stm::{atomically, TI32};
//!
//! let var = TI32::new(0);
//!
//! let x = atomically(|tx| {
//!     var.write(tx, 42)?;
//!     var.read(tx)
//! });
//!
//! println!("var = {}", x);
//! ```
//!
//! ## STM safety
//!
//! Software transactional memory is completely safe in the terms that Rust
//! considers safe. Still there are multiple rules that you should obey when
//! dealing with software transactional memory:
//!
//! - Do not run code with side effects, especially no IO-code, because STM repeats
//!   the computation when it detects inconsistent state. Return a closure if you
//!   have to.
//! - Do not handle the error types yourself, unless you absolutely know what you
//!   are doing. Use `Transaction::or` to combine alternative paths. Always use `?`
//!   and never ignore a `StmClosureResult`.
//! - Do not run `atomically` inside of another. `atomically` is designed to have
//!   side effects and will therefore break STM's assumptions. Nested calls are
//!   detected at runtime and handled with panic. When you use STM in the inner of a
//!   function, express it in the public interface by taking `&mut Transaction` as a
//!   parameter and returning `StmClosureResult<T>`. Callers can safely compose it into
//!   larger blocks.
//! - Do not mix locks and transactions. Your code will easily deadlock or slow
//!   unpredictably.
//!
//! ## Speed
//!
//! Generally keep your atomic blocks as small as possible, because the more time
//! you spend, the more likely it is to collide with other threads. Every used
//! transactional variable increases the chance of collisions. Therefore you should
//! keep the amount of accessed variables as low as needed.
//!
//! ## Profiling
//!
//! The `profiling` feature can be enabled to add event counters to transaction. Their values can
//! be retrieved by passing a reference to `TransactionTallies` to the new entry functions:
//! `profile_atomically`, ...
//!
//! <div class="warning">
//!
//! Do not use the `profiling` feature if you are benchmarking execution times. While regular entry
//! functions (`atomically`, `atomically_with_err`) are still available, they internally implement
//! counters without giving public access to their value. This is done to avoid breaking the API
//! when the feature is enabled.
//!
//! </div>

// Some notes on how the content of the paper is implemented in practice.
//
// This crate implements the routines described in Algorithm 1 from
// _Boosting Transactional Memory with Stricter Serializability_, Sutra et al., 2018,
// https://doi.org/10.1007/978-3-319-92408-3_11
//
// ## Variant
//
// The implementation uses the disjoint-access parallel variant discussed in
// Section 3.5. Process clocks are not read or advanced; transaction-local clocks are still
// used to avoid validating the snapshot on every read.
//
// ## Lockless Pseudocode Mapping
//
// - `loc(x)` and `lock(x)` / `isLocked(x)` / `unlock(x)` map to a lockless two-word
//   `VarControlBlock`:
//     - `meta: AtomicU64` packs either an unlocked 63-bit timestamp (`ts << 1`) or an
//       active write lock (`(tx_id << 1) | 1`).
//     - `value: AtomicU64` stores the raw 64-bit primitive representation.
//   Readers perform wait-free invisible seqlock loads (`meta(Acquire)` -> `value(Relaxed)` ->
//   `fence(Acquire)` -> `meta(Relaxed)`), matching SSER+'s invisible read guarantee without
//   requiring 128-bit CAS instructions or any OS/spin locks.
// - `clock(T)` maps to `Transaction::clock` (reset to `0` on abort/retry).
// - `rs(T)` maps to `Transaction::reads`, keyed by variable identity and storing observed
//   timestamps.
// - `ws(T)` maps to `Transaction::writes`, keyed by variable identity and storing unboxed
//   raw `u64` values alongside the `prev_timestamp` observed when acquiring the lock.
// - `extend(T, t)` maps to `Transaction::extend`, which validates non-obsolete reads and
//   advances the transaction clock.
// - `commit(T)` maps to `Transaction::commit`, which validates, advances the transaction
//   clock for write transactions, issues a `Release` fence, stores all deferred writes with
//   one timestamp (atomically unlocking `meta`), and wakes retry waiters via a lock-free
//   Treiber waiter stack (`AtomicPtr`).
//
// `Transaction::or` marks reads from a retried first branch as obsolete. They are retained
// for `wait-on-retry` wakeups but skipped by snapshot validation, matching the existing
// `fast-stm` branch-composition semantics.

#![allow(unexpected_cfgs)]
#![cfg_attr(nightly, feature(doc_cfg))]
#![warn(clippy::pedantic)]
#![allow(clippy::missing_errors_doc)]
#![allow(clippy::missing_panics_doc)]
#![allow(clippy::module_name_repetitions)]
#![allow(clippy::mutable_key_type)]
#![allow(clippy::must_use_candidate)]
#![allow(clippy::should_panic_without_expect)]

mod result;
mod transaction;
mod tvar;

#[cfg(test)]
mod test;

pub use result::*;
pub use transaction::Transaction;
pub use transaction::TransactionControl;
pub use tvar::{
    TBool, TChar, TIsize, TPtr, TUsize, TransactionalVar, TF32, TF64, TI16, TI32, TI64, TI8, TU16,
    TU32, TU64, TU8,
};

#[cfg(feature = "profiling")]
pub use transaction::TransactionTallies;

#[macro_export]
macro_rules! try_or_coerce {
    ($op: expr, $to: ident) => {
        $op.map_err(|e| match e {
            $crate::TransactionError::Abort(e) => $crate::TransactionError::Abort($to::from(e)),
            $crate::TransactionError::Stm(e) => $crate::TransactionError::Stm(e),
        })?
    };
}

#[inline]
pub fn abort<T, E>(e: E) -> TransactionClosureResult<T, E> {
    Err(TransactionError::Abort(e))
}

#[inline]
pub fn retry<T>() -> StmClosureResult<T> {
    Err(StmError::Retry)
}

pub fn atomically<T, F>(f: F) -> T
where
    F: Fn(&mut Transaction) -> StmClosureResult<T>,
{
    Transaction::with(f)
}

pub fn atomically_with_err<T, E, F>(f: F) -> Result<T, E>
where
    F: Fn(&mut Transaction) -> TransactionClosureResult<T, E>,
{
    Transaction::with_err(f)
}

#[inline]
pub fn unwrap_or_retry<T>(option: Option<T>) -> StmClosureResult<T> {
    match option {
        Some(x) => Ok(x),
        None => retry(),
    }
}

#[inline]
pub fn unwrap_or_abort<T, E>(option: Option<T>, e: E) -> TransactionClosureResult<T, E> {
    match option {
        Some(x) => Ok(x),
        None => abort(e),
    }
}

#[inline]
pub fn guard(cond: bool) -> StmClosureResult<()> {
    if cond {
        Ok(())
    } else {
        retry()
    }
}

#[inline]
pub fn optionally<T, F>(tx: &mut Transaction, f: F) -> StmClosureResult<Option<T>>
where
    F: Fn(&mut Transaction) -> StmClosureResult<T>,
{
    tx.or(|t| f(t).map(Some), |_| Ok(None))
}

#[cfg(feature = "bench")]
pub fn init_transaction() -> Transaction {
    Transaction::default()
}

#[cfg(feature = "bench")]
pub fn commit_transaction(t: &mut Transaction) -> bool {
    t.commit()
}

#[cfg(feature = "profiling")]
pub fn profile_atomically<T, F>(f: F) -> (T, TransactionTallies)
where
    F: Fn(&mut Transaction) -> StmClosureResult<T>,
{
    Transaction::profile_with(f)
}

#[cfg(feature = "profiling")]
pub fn profile_atomically_with_err<T, E, F>(f: F) -> (Result<T, E>, TransactionTallies)
where
    F: Fn(&mut Transaction) -> TransactionClosureResult<T, E>,
{
    Transaction::profile_with_err(f)
}

#[cfg(test)]
mod test_lib {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn infinite_retry() {
        let terminated = test::terminates(300, || {
            let _infinite_retry: i32 = atomically(|_| retry());
        });
        assert!(!terminated);
    }

    #[test]
    fn stm_nested() {
        let var = TI32::new(0);

        let x = atomically(|tx| {
            var.write(tx, 42)?;
            var.read(tx)
        });

        assert_eq!(42, x);
    }

    #[test]
    fn threaded() {
        let var = TI32::new(0);
        let varc = var.clone();

        let x = test::async_test(
            800,
            move || {
                atomically(|tx| {
                    let x = varc.read(tx)?;
                    if x == 0 {
                        retry()
                    } else {
                        Ok(x)
                    }
                })
            },
            || {
                thread::sleep(Duration::from_millis(100));
                atomically(|tx| var.write(tx, 42));
            },
        )
        .unwrap();

        assert_eq!(42, x);
    }

    #[test]
    fn read_write_interfere() {
        let var = TI32::new(0);
        let varc = var.clone();

        let t = thread::spawn(move || {
            atomically(|tx| {
                let x = varc.read(tx)?;
                thread::sleep(Duration::from_millis(300));
                varc.write(tx, x + 10)
            });
        });

        thread::sleep(Duration::from_millis(100));
        atomically(|tx| var.write(tx, 32));

        let _ = t.join();
        assert_eq!(42, var.read_atomic());
    }

    #[test]
    fn or_simple() {
        let var = TI32::new(42);

        let x = atomically(|tx| tx.or(|_| retry(), |tx| var.read(tx)));

        assert_eq!(x, 42);
    }

    #[test]
    fn or_nocommit() {
        let var = TI32::new(42);

        let x = atomically(|tx| {
            tx.or(
                |tx| {
                    var.write(tx, 23)?;
                    retry()
                },
                |tx| var.read(tx),
            )
        });

        assert_eq!(x, 42);
        assert_eq!(var.read_atomic(), 42);
    }

    #[test]
    fn or_nested_first() {
        let var = TI32::new(42);

        let x = atomically(|tx| tx.or(|tx| tx.or(|_| retry(), |_| retry()), |tx| var.read(tx)));

        assert_eq!(x, 42);
    }

    #[test]
    fn or_nested_second() {
        let var = TI32::new(42);

        let x = atomically(|tx| tx.or(|_| retry(), |t| t.or(|t2| var.read(t2), |_| retry())));

        assert_eq!(x, 42);
    }

    #[test]
    fn unwrap_some() {
        let x = Some(42);
        let y = atomically(|_| unwrap_or_retry(x));
        assert_eq!(y, 42);
    }

    #[test]
    fn unwrap_none() {
        let x: Option<i32> = None;
        assert_eq!(unwrap_or_retry(x), retry());
    }

    #[test]
    fn guard_true() {
        let x = guard(true);
        assert_eq!(x, Ok(()));
    }

    #[test]
    fn guard_false() {
        let x = guard(false);
        assert_eq!(x, retry());
    }

    #[test]
    fn optionally_succeed() {
        let x = atomically(|t| optionally(t, |_| Ok(42)));
        assert_eq!(x, Some(42));
    }

    #[test]
    fn optionally_fail() {
        let x: Option<i32> = atomically(|t| optionally(t, |_| retry()));
        assert_eq!(x, None);
    }

    #[test]
    fn abort_returns_user_error() {
        #[derive(Debug, Eq, PartialEq)]
        struct MyError;

        let execute_once: Result<u32, _> = atomically_with_err(|_| abort(MyError));
        assert_eq!(execute_once, Err(MyError));
    }

    #[test]
    fn nested_transaction_panics() {
        let result = std::panic::catch_unwind(|| {
            Transaction::with(|_| {
                Transaction::with(|_| Ok(42));
                Ok(1)
            });
        });

        assert!(result.is_err());
    }

    #[test]
    fn transaction_simple() {
        let x = Transaction::with(|_| Ok(42));
        assert_eq!(x, 42);
    }

    #[test]
    fn transaction_read() {
        let read = TI32::new(42);

        let x = Transaction::with(|trans| read.read(trans));

        assert_eq!(x, 42);
    }

    #[test]
    fn transaction_with_control_abort_on_single_run() {
        let read = TI32::new(42);

        let x = Transaction::with_control(|_| TransactionControl::Abort, |tx| read.read(tx));

        assert_eq!(x, Some(42));
    }

    #[test]
    fn transaction_with_control_abort_on_retry() {
        let x: Option<i32> =
            Transaction::with_control(|_| TransactionControl::Abort, |_| Err(StmError::Retry));

        assert_eq!(x, None);
    }

    #[test]
    fn transaction_write() {
        let write = TI32::new(42);

        Transaction::with(|trans| write.write(trans, 0));

        assert_eq!(write.read_atomic(), 0);
    }

    #[test]
    fn transaction_copy() {
        let read = TI32::new(42);
        let write = TI32::new(0);

        Transaction::with(|trans| {
            let r = read.read(trans)?;
            write.write(trans, r)
        });

        assert_eq!(write.read_atomic(), 42);
    }

    #[test]
    fn transaction_control_stuff() {
        let read = TI32::new(42);
        let write = TI32::new(0);

        Transaction::with(|trans| {
            let r = read.read(trans)?;
            write.write(trans, r)
        });

        assert_eq!(write.read_atomic(), 42);
    }

    #[test]
    fn stale_redundant_read_fails() {
        let var = TI32::new(0);
        let mut tx = Transaction::default();

        assert_eq!(tx.read(&var), Ok(0));
        atomically(|other| var.write(other, 1));

        assert_eq!(tx.read(&var), Err(StmError::Failure));
    }

    #[test]
    fn locked_read_fails() {
        let var = TI32::new(0);
        let mut writer = Transaction::default();
        let mut reader = Transaction::default();

        writer.write(&var, 1).unwrap();

        assert_eq!(reader.read(&var), Err(StmError::Failure));
    }

    #[test]
    fn write_write_conflict_fails() {
        let var = TI32::new(0);
        let mut tx1 = Transaction::default();
        let mut tx2 = Transaction::default();

        tx1.write(&var, 1).unwrap();

        assert_eq!(tx2.write(&var, 2), Err(StmError::Failure));
    }

    #[test]
    fn commit_validates_read_set() {
        let var = TI32::new(0);
        let mut tx = Transaction::default();

        assert_eq!(tx.read(&var), Ok(0));
        atomically(|other| var.write(other, 1));

        assert!(!tx.commit());
        assert_eq!(var.read_atomic(), 1);
    }

    #[test]
    fn modify_and_exchange_work() {
        let var = TI32::new(21);

        atomically(|tx| var.modify(tx, |x| x * 2));
        let old = atomically(|tx| var.exchange(tx, 7));

        assert_eq!(old, 42);
        assert_eq!(var.read_atomic(), 7);
    }

    #[test]
    fn panic_rolls_back_writes() {
        let var = TI32::new(0);

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            atomically(|tx| -> StmClosureResult<()> {
                var.write(tx, 1)?;
                panic!("abort transaction");
            });
        }));

        assert!(result.is_err());
        assert_eq!(var.read_atomic(), 0);
    }

    #[test]
    fn test_read_atomic() {
        let var = TI32::new(42);

        assert_eq!(42, var.read_atomic());
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn all_primitive_types_roundtrip() {
        macro_rules! check_primitive {
            ($ty:ident, $init:expr, $next:expr, $exch:expr) => {{
                let v = $ty::default();
                let v2 = v.clone();
                assert!($ty::ref_eq(&v, &v2));
                assert!(!$ty::ref_eq(&v, &$ty::new($init)));
                assert!(!format!("{v:?}").is_empty());

                v.write_atomic($init);
                assert_eq!(v.read_atomic(), $init);

                atomically(|tx| v.write(tx, $next));
                assert_eq!(v.read_atomic(), $next);

                let prev = atomically(|tx| v.exchange(tx, $exch));
                assert_eq!(prev, $next);
                assert_eq!(v.read_atomic(), $exch);

                atomically(|tx| v.modify(tx, |_| $init));
                assert_eq!(v.read_atomic(), $init);
            }};
        }

        check_primitive!(TBool, false, true, false);
        check_primitive!(TI8, i8::MIN, -1, i8::MAX);
        check_primitive!(TU8, 0, 128, u8::MAX);
        check_primitive!(TI16, i16::MIN, -1234, i16::MAX);
        check_primitive!(TU16, 0, 42_000, u16::MAX);
        check_primitive!(TI32, i32::MIN, -987_654, i32::MAX);
        check_primitive!(TU32, 0, 3_000_000_000, u32::MAX);
        check_primitive!(TI64, i64::MIN, -1, i64::MAX);
        check_primitive!(TU64, 0, 0xDEAD_BEEF_CAFE_BABE, u64::MAX);
        check_primitive!(TIsize, isize::MIN, -42, isize::MAX);
        check_primitive!(TUsize, 0, 123_456, usize::MAX);
        check_primitive!(TChar, '\0', 'λ', '🦀');

        // Floats: verify exact bit preservation including -0.0 and NaN.
        let f32_var = TF32::new(-0.0_f32);
        assert_eq!(f32_var.read_atomic().to_bits(), (-0.0_f32).to_bits());
        atomically(|tx| f32_var.write(tx, f32::NAN));
        assert!(f32_var.read_atomic().is_nan());
        let old_f32 = atomically(|tx| f32_var.exchange(tx, 3.25_f32));
        assert!(old_f32.is_nan());
        assert_eq!(f32_var.read_atomic().to_bits(), 3.25_f32.to_bits());

        let f64_var = TF64::new(-0.0_f64);
        assert_eq!(f64_var.read_atomic().to_bits(), (-0.0_f64).to_bits());
        atomically(|tx| f64_var.write(tx, f64::NAN));
        assert!(f64_var.read_atomic().is_nan());
        let old_f64 = atomically(|tx| f64_var.exchange(tx, std::f64::consts::PI));
        assert!(old_f64.is_nan());
        assert_eq!(
            f64_var.read_atomic().to_bits(),
            std::f64::consts::PI.to_bits()
        );

        // Raw pointer (`TPtr<T>`) with provenance preservation.
        let mut a = 11_u32;
        let mut b = 22_u32;
        let pa: *mut u32 = &raw mut a;
        let pb: *mut u32 = &raw mut b;
        let ptr_var: TPtr<u32> = TPtr::default();
        assert!(ptr_var.read_atomic().is_null());
        assert!(!format!("{ptr_var:?}").is_empty());
        let ptr_var_clone = ptr_var.clone();
        assert!(TPtr::ref_eq(&ptr_var, &ptr_var_clone));

        atomically(|tx| ptr_var.write(tx, pa));
        let old_ptr = atomically(|tx| ptr_var.exchange(tx, pb));
        assert_eq!(old_ptr, pa);
        let current_ptr = atomically(|tx| ptr_var.read(tx));
        assert_eq!(current_ptr, pb);
        // SAFETY: `b` is still alive and uniquely borrowed here.
        assert_eq!(unsafe { *current_ptr }, 22);
    }

    #[test]
    fn heterogeneous_transaction() {
        let flag = TBool::new(false);
        let count = TU64::new(10);
        let delta = TI8::new(-3);
        let ratio = TF64::new(1.5);
        let tag = TChar::new('a');

        let sum = atomically(|tx| {
            let c = count.read(tx)?;
            let d = delta.read(tx)?;
            let next = c.checked_add_signed(i64::from(d)).unwrap();
            count.write(tx, next)?;
            flag.write(tx, true)?;
            ratio.modify(tx, |r| r * 2.0)?;
            tag.write(tx, 'z')?;
            Ok(next)
        });

        assert_eq!(sum, 7);
        assert!(flag.read_atomic());
        assert_eq!(count.read_atomic(), 7);
        assert_eq!(ratio.read_atomic().to_bits(), 3.0_f64.to_bits());
        assert_eq!(tag.read_atomic(), 'z');
    }

    #[test]
    fn write_before_retry_does_not_deadlock() {
        let var = TI32::new(0);
        let var_worker = var.clone();

        let result = test::async_test(
            1000,
            move || {
                atomically(|tx| {
                    let x = var_worker.read(tx)?;
                    // Acquire the write lock BEFORE calling `retry()`.
                    // Write locks must be released before waiting so writers can proceed.
                    var_worker.write(tx, x + 1)?;
                    if x == 0 {
                        retry()
                    } else {
                        Ok(x + 1)
                    }
                })
            },
            || {
                thread::sleep(Duration::from_millis(50));
                atomically(|tx| var.write(tx, 10));
            },
        );

        assert_eq!(result, Some(11));
        assert_eq!(var.read_atomic(), 11);
    }

    #[test]
    fn or_preserves_outer_write_lock() {
        let outer = TI32::new(1);
        let inner = TI32::new(2);
        let mut tx1 = Transaction::default();
        let mut tx2 = Transaction::default();

        // Acquire write lock on `outer` before entering `or`.
        tx1.write(&outer, 10).unwrap();

        let res = tx1.or(
            |tx| {
                // Modify `outer` and acquire `inner`, then retry.
                tx.write(&outer, 99)?;
                tx.write(&inner, 20)?;
                retry()
            },
            |tx| {
                // `outer` must still be locked by `tx1` (with restored value 10),
                // while `inner` must have been unlocked so `tx2` can write it.
                assert_eq!(tx.read(&outer), Ok(10));
                Ok(10)
            },
        );
        assert_eq!(res, Ok(10));

        // Another transaction must still see `outer` locked by `tx1`,
        // while `inner` must be free to write.
        assert_eq!(tx2.write(&outer, 777), Err(StmError::Failure));
        assert_eq!(tx2.write(&inner, 200), Ok(()));
        assert!(tx2.commit());
        assert!(tx1.commit());

        assert_eq!(outer.read_atomic(), 10);
        assert_eq!(inner.read_atomic(), 200);
    }

    #[test]
    fn retry_resets_transaction_clock() {
        let high = TI32::new(0);
        let x = TI32::new(0);
        let y = TI32::new(0);

        // Bump `high` to a high timestamp (5), while `x` and `y` stay at timestamp 0.
        for i in 1..=5 {
            atomically(|t| high.write(t, i));
        }

        let attempt = std::sync::atomic::AtomicUsize::new(0);
        let x_for_updater = x.clone();
        let y_for_updater = y.clone();

        let observed = atomically(|tx| {
            let n = attempt.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                // Advance tx.clock to 5, then fail to trigger `clear()`.
                let _ = high.read(tx)?;
                return Err(StmError::Failure);
            }

            // On attempt 1, tx.clock must have been reset to 0.
            // Reading x (ts=0) then committing x & y to ts=1 and reading y (ts=1)
            // MUST trigger `extend(1)` and abort rather than returning (0, 1)!
            let xv = x.read(tx)?;
            if n == 1 {
                let mut other = Transaction::default();
                other.write(&x_for_updater, 1).unwrap();
                other.write(&y_for_updater, 1).unwrap();
                assert!(other.commit());
            }
            let yv = y.read(tx)?;
            Ok((xv, yv))
        });

        assert_eq!(observed, (1, 1));
    }

    #[test]
    fn read_then_write_detects_concurrent_update() {
        let high = TI32::new(0);
        let target = TI32::new(0);

        // Bump `high` to timestamp 5.
        for i in 1..=5 {
            atomically(|t| high.write(t, i));
        }

        let mut tx = Transaction::default();
        assert_eq!(tx.read(&high), Ok(5));
        assert_eq!(tx.read(&target), Ok(0));

        // Concurrently commit `target` to timestamp 1 (still < tx.clock == 5).
        atomically(|other| target.write(other, 10));

        // Writing `target` must detect that its timestamp changed since `read`
        // and release the lock cleanly.
        assert_eq!(tx.write(&target, 20), Err(StmError::Failure));
        assert_eq!(target.read_atomic(), 10);

        // Verify `target` was unlocked cleanly.
        let mut tx2 = Transaction::default();
        assert_eq!(tx2.read(&target), Ok(10));
    }

    #[test]
    fn write_atomic_updates_value_directly() {
        let var = TI32::new(0);
        var.write_atomic(123);
        assert_eq!(var.read_atomic(), 123);
        assert_eq!(atomically(|tx| var.read(tx)), 123);
    }

    #[test]
    fn concurrent_bank_transfers_stress() {
        const NUM_ACCOUNTS: usize = 16;
        const INITIAL_BALANCE: i64 = 1_000;
        const NUM_THREADS: usize = 8;
        const OPS_PER_THREAD: usize = 2_000;

        let accounts: Arc<Vec<TI64>> = Arc::new(
            (0..NUM_ACCOUNTS)
                .map(|_| TI64::new(INITIAL_BALANCE))
                .collect(),
        );

        let mut handles = Vec::with_capacity(NUM_THREADS);
        for tid in 0..NUM_THREADS {
            let accounts = Arc::clone(&accounts);
            handles.push(thread::spawn(move || {
                let mut state = (tid as u64)
                    .wrapping_add(1)
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15);
                for _ in 0..OPS_PER_THREAD {
                    // Simple xorshift64* PRNG for deterministic contention.
                    state ^= state >> 12;
                    state ^= state << 25;
                    state ^= state >> 27;
                    let r = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
                    let from = usize::try_from(r % (NUM_ACCOUNTS as u64)).unwrap();
                    let to = usize::try_from((r >> 16) % (NUM_ACCOUNTS as u64)).unwrap();
                    if from == to {
                        continue;
                    }
                    let amount = i64::try_from((r >> 32) % 10).unwrap() + 1;

                    atomically(|tx| {
                        let from_bal = accounts[from].read(tx)?;
                        let to_bal = accounts[to].read(tx)?;
                        accounts[from].write(tx, from_bal - amount)?;
                        accounts[to].write(tx, to_bal + amount)?;
                        Ok(())
                    });
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let total: i64 = atomically(|tx| {
            let mut sum = 0_i64;
            for acc in accounts.iter() {
                sum += acc.read(tx)?;
            }
            Ok(sum)
        });
        assert_eq!(
            total,
            i64::try_from(NUM_ACCOUNTS).unwrap() * INITIAL_BALANCE
        );
    }

    #[cfg(feature = "profiling")]
    #[test]
    fn profiling_tallies() {
        let var = TU32::new(1);
        let (val, tallies) = profile_atomically(|tx| {
            let a = var.read(tx)?;
            let b = var.read(tx)?;
            var.write(tx, a + b)?;
            var.read(tx)
        });

        assert_eq!(val, 2);
        assert_eq!(
            tallies
                .n_attempts
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(tallies.n_read.load(std::sync::atomic::Ordering::Relaxed), 3);
        assert_eq!(
            tallies
                .n_redundant_read
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(
            tallies
                .n_read_after_write
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(
            tallies.n_write.load(std::sync::atomic::Ordering::Relaxed),
            1
        );

        let (res, err_tallies): (Result<u32, &str>, _) =
            profile_atomically_with_err(|_| abort("cancelled"));
        assert_eq!(res, Err("cancelled"));
        assert_eq!(
            err_tallies
                .n_attempts
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }
}
