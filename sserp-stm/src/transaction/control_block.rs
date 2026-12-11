use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, Thread};

pub struct ControlBlock {
    thread: Thread,
    blocked: AtomicBool,
}

impl Default for ControlBlock {
    fn default() -> Self {
        Self::new()
    }
}

impl ControlBlock {
    pub fn new() -> ControlBlock {
        ControlBlock {
            thread: thread::current(),
            blocked: AtomicBool::new(true),
        }
    }

    pub fn set_changed(&self) {
        if self.blocked.swap(false, Ordering::SeqCst) {
            self.thread.unpark();
        }
    }

    pub fn wait(&self) {
        debug_assert_eq!(
            thread::current().id(),
            self.thread.id(),
            "ControlBlock::wait must be called on the thread that created it"
        );
        while self.blocked.load(Ordering::SeqCst) {
            thread::park();
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::test::terminates;
    use std::sync::{mpsc, Arc};
    use std::time::Duration;

    #[test]
    fn blocked() {
        let (ctrl_tx, ctrl_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();

        let handle = thread::spawn(move || {
            let ctrl = Arc::new(ControlBlock::new());
            ctrl_tx.send(ctrl.clone()).unwrap();
            ctrl.wait();
            let _ = done_tx.send(());
        });

        let ctrl = ctrl_rx.recv().unwrap();
        assert!(done_rx.recv_timeout(Duration::from_millis(100)).is_err());

        // Wake and join so the test thread cleans up properly.
        ctrl.set_changed();
        assert!(done_rx.recv_timeout(Duration::from_millis(500)).is_ok());
        handle.join().unwrap();
    }

    #[test]
    fn wait_after_change() {
        assert!(terminates(50, || {
            let ctrl = ControlBlock::new();
            ctrl.set_changed();
            ctrl.wait();
        }));
    }

    #[test]
    fn wait_after_multiple_changes() {
        assert!(terminates(50, || {
            let ctrl = ControlBlock::new();
            ctrl.set_changed();
            ctrl.set_changed();
            ctrl.set_changed();
            ctrl.set_changed();
            ctrl.wait();
        }));
    }

    #[test]
    fn wait_threaded_wakeup() {
        let (ctrl_tx, ctrl_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();

        let handle = thread::spawn(move || {
            let ctrl = Arc::new(ControlBlock::new());
            ctrl_tx.send(ctrl.clone()).unwrap();
            ctrl.wait();
            let _ = done_tx.send(());
        });

        let ctrl = ctrl_rx.recv().unwrap();
        // Give the waiter thread time to enter `thread::park()` so we exercise real unparking.
        thread::sleep(Duration::from_millis(20));
        ctrl.set_changed();

        assert!(done_rx.recv_timeout(Duration::from_millis(500)).is_ok());
        handle.join().unwrap();
    }

    #[test]
    fn wait_threaded_wakeup_repeated() {
        for _ in 0..50 {
            let (ctrl_tx, ctrl_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel();

            let handle = thread::spawn(move || {
                let ctrl = Arc::new(ControlBlock::new());
                ctrl_tx.send(ctrl.clone()).unwrap();
                ctrl.wait();
                let _ = done_tx.send(());
            });

            let ctrl = ctrl_rx.recv().unwrap();
            thread::sleep(Duration::from_millis(2));
            ctrl.set_changed();

            assert!(done_rx.recv_timeout(Duration::from_millis(500)).is_ok());
            handle.join().unwrap();
        }
    }
}
