//! Used by the other [`EventLoop`][super::EventLoop] implementations to spawn threads for running
//! tasks in the background without blocking the GUI thread.
//!
//! This is essentially a slimmed down version of the `LinuxEventLoop`.

use anymap3::Entry;
use nice_plug_core::nice_trace;
use parking_lot::Mutex;
use std::sync::{Arc, LazyLock, Weak};
use std::thread::{self, JoinHandle};

use super::MainThreadExecutor;
use crate::util::permit_alloc;

/// See the module's documentation. This is a background thread that can be used to run tasks on.
/// The implementation shares a single thread between all of a plugin's instances hosted in the same
/// process.
pub(crate) struct BackgroundThread<T, E> {
    /// The object that actually executes the task `T`. We'll send a weak reference to this to the
    /// worker thread whenever a task needs to be executed. This allows multiple plugin instances to
    /// share the same worker thread.
    executor: Weak<E>,
    /// A thread that act as our worker thread. When [`schedule()`][Self::schedule()] is called,
    /// this thread will be woken up to execute the task on the executor. When the last worker
    /// thread handle gets dropped the thread is shut down.
    worker_thread: Arc<WorkerThread<T, E>>,
}

/// A handle for the singleton worker thread. This lets multiple instances of the same plugin share
/// a worker thread, and when the last instance gets dropped the worker thread gets terminated.
struct WorkerThread<T, E> {
    tasks_sender: crossbeam::channel::Sender<Message<T, E>>,
    /// The thread's join handle. Joined when the WorkerThread is dropped.
    join_handle: Option<JoinHandle<()>>,
}

/// A message for communicating with the worker thread.
enum Message<T, E> {
    /// A new task for the event loop to execute along with the executor that should execute the
    /// task. A reference to the executor is sent alongside because multiple plugin instances may
    /// share the same background thread.
    Task((T, Weak<E>)),
    /// Shut down the worker thread. Send when the last reference to the thread is dropped.
    Shutdown,
}

impl<T, E> BackgroundThread<T, E>
where
    T: Send + 'static,
    E: MainThreadExecutor<T> + 'static,
{
    pub fn get_or_create(executor: Weak<E>) -> Self {
        Self {
            executor,
            // The same worker thread can be shared by multiple instances. Lifecycle management
            // happens through reference counting.
            worker_thread: get_or_create_worker_thread(),
        }
    }

    pub fn schedule(&self, task: T) -> bool {
        // NOTE: This may check the current thread ID, which involves an allocation whenever this
        //       first happens on a new thread because of the way thread local storage works
        permit_alloc(|| {
            self.worker_thread
                .tasks_sender
                .try_send(Message::Task((task, self.executor.clone())))
                .is_ok()
        })
    }
}

// Rust does not allow us to use the `T` and `E` type variable in statics, so this is a
// workaround to have a singleton that also works if for whatever reason there are multiple `T`
// and `E`s in a single process (won't happen with normal plugin usage, but who knows).
static HANDLE_MAP: LazyLock<Mutex<anymap3::Map<dyn std::any::Any + Send>>> =
    LazyLock::new(|| Mutex::new(anymap3::Map::new()));

impl<T: Send + 'static, E: MainThreadExecutor<T> + 'static> WorkerThread<T, E> {
    fn spawn() -> Self {
        let (tasks_sender, tasks_receiver) =
            crossbeam::channel::bounded(super::TASK_QUEUE_CAPACITY);
        let join_handle = thread::Builder::new()
            .name(String::from("bg-worker"))
            .spawn(move || worker_thread(tasks_receiver))
            .expect("Could not spawn background worker thread");

        Self {
            join_handle: Some(join_handle),
            tasks_sender,
        }
    }
}

impl<T, E> Drop for WorkerThread<T, E> {
    fn drop(&mut self) {
        let join_handle = self
            .join_handle
            .take()
            // Only possible if the WorkerThread got dropped twice, somehow?
            .expect("Missing Worker thread JoinHandle");

        // If the last instance was closed while one of its tasks was running, then the worker held
        // the last reference to it and this runs on the worker itself. It can't join itself. It
        // stops on its own once the sender is dropped, right after this.
        if join_handle.thread().id() == thread::current().id() {
            return;
        }

        // Otherwise the thread is shut down and joined when the handle is dropped. Sending only
        // fails if the thread has already stopped, and then there's nothing left to shut down.
        let _ = self.tasks_sender.send(Message::Shutdown);
        join_handle.join().expect("Worker thread panicked");
    }
}

/// Either acquire a handle for an existing worker thread or create one if it does not yet exists.
/// This allows multiple plugin instances to share a worker thread. Reference counting happens
/// automatically as part of this function and `WorkerThreadHandle`'s lifecycle.
fn get_or_create_worker_thread<T, E>() -> Arc<WorkerThread<T, E>>
where
    T: Send + 'static,
    E: MainThreadExecutor<T> + 'static,
{
    let mut handle_map = HANDLE_MAP.lock();

    match handle_map.entry::<Weak<WorkerThread<T, E>>>() {
        Entry::Occupied(mut entry) => {
            let weak = entry.get_mut();
            if let Some(arc) = weak.upgrade() {
                arc
            } else {
                let arc = Arc::new(WorkerThread::spawn());
                *weak = Arc::downgrade(&arc);
                arc
            }
        }
        Entry::Vacant(entry) => {
            let arc = Arc::new(WorkerThread::spawn());
            entry.insert(Arc::downgrade(&arc));
            arc
        }
    }
}

/// The worker thread used in [`EventLoop`] that executes incoming tasks on the event loop's
/// executor.
fn worker_thread<T, E>(tasks_receiver: crossbeam::channel::Receiver<Message<T, E>>)
where
    T: Send,
    E: MainThreadExecutor<T> + 'static,
{
    loop {
        match tasks_receiver.recv() {
            Ok(Message::Task((task, executor))) => match executor.upgrade() {
                Some(e) => e.execute(task, true),
                // That instance was closed with this task still queued. Other instances may share
                // this thread, so it keeps running until the last one shuts it down.
                None => nice_trace!("Skipped a task whose executor is no longer alive"),
            },
            Ok(Message::Shutdown) => return,
            Err(err) => {
                nice_trace!(
                    "Worker thread got disconnected unexpectedly, shutting down: {}",
                    err
                );
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(5);

    enum Task {
        /// Reports that it started, then waits until it's told to go on.
        Block(mpsc::Sender<()>, mpsc::Receiver<()>),
        Report(mpsc::Sender<()>),
    }

    /// `ID` gives each test a worker thread of its own, since they're shared by type.
    struct Executor<const ID: usize>;

    impl<const ID: usize> MainThreadExecutor<Task> for Executor<ID> {
        fn execute(&self, task: Task, _is_gui_thread: bool) {
            match task {
                Task::Block(started, go_on) => {
                    started.send(()).unwrap();
                    let _ = go_on.recv_timeout(TIMEOUT);
                }
                Task::Report(done) => done.send(()).unwrap(),
            }
        }
    }

    /// Two instances of a plugin. The first keeps the worker busy while the second queues a task
    /// and closes, so the worker reaches that task after its executor is gone.
    fn close_an_instance_with_a_task_queued<const ID: usize>()
    -> (Arc<Executor<ID>>, BackgroundThread<Task, Executor<ID>>) {
        let open = Arc::new(Executor::<ID>);
        let open_thread = BackgroundThread::get_or_create(Arc::downgrade(&open));
        let closing = Arc::new(Executor::<ID>);
        let closing_thread = BackgroundThread::get_or_create(Arc::downgrade(&closing));

        let (started_tx, started_rx) = mpsc::channel();
        let (go_on_tx, go_on_rx) = mpsc::channel();
        assert!(open_thread.schedule(Task::Block(started_tx, go_on_rx)));
        started_rx.recv_timeout(TIMEOUT).unwrap();
        assert!(closing_thread.schedule(Task::Report(mpsc::channel().0)));
        drop(closing);
        drop(closing_thread);
        go_on_tx.send(()).unwrap();
        // Long enough for the worker to reach the closed instance's task.
        thread::sleep(Duration::from_millis(200));

        (open, open_thread)
    }

    #[test]
    fn closing_an_instance_with_a_task_queued_leaves_the_others_working() {
        let (_open, open_thread) = close_an_instance_with_a_task_queued::<0>();

        let (done_tx, done_rx) = mpsc::channel();
        let scheduled = open_thread.schedule(Task::Report(done_tx));
        let ran = done_rx.recv_timeout(TIMEOUT).is_ok();
        // Dropping the handle can panic too, which is the other test's business.
        std::mem::forget(open_thread);
        assert!(scheduled, "the task wasn't accepted");
        assert!(ran, "the task never ran");
    }

    /// Owns its background thread, as the plugin wrappers do.
    struct Wrapper {
        background_thread: Mutex<Option<BackgroundThread<Task, Wrapper>>>,
        closed: mpsc::Sender<bool>,
    }

    impl MainThreadExecutor<Task> for Wrapper {
        fn execute(&self, task: Task, is_gui_thread: bool) {
            Executor::<2>.execute(task, is_gui_thread);
        }
    }

    impl Drop for Wrapper {
        fn drop(&mut self) {
            let background_thread = self.background_thread.lock().take();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(background_thread);
            }));
            let _ = self.closed.send(result.is_ok());
        }
    }

    #[test]
    fn an_instance_closed_while_its_task_runs_closes_cleanly_on_the_worker() {
        let (closed_tx, closed_rx) = mpsc::channel();
        let wrapper = Arc::new(Wrapper {
            background_thread: Mutex::new(None),
            closed: closed_tx,
        });
        *wrapper.background_thread.lock() =
            Some(BackgroundThread::get_or_create(Arc::downgrade(&wrapper)));

        let (started_tx, started_rx) = mpsc::channel();
        let (go_on_tx, go_on_rx) = mpsc::channel();
        let task = Task::Block(started_tx, go_on_rx);
        assert!(
            wrapper
                .background_thread
                .lock()
                .as_ref()
                .unwrap()
                .schedule(task)
        );
        started_rx.recv_timeout(TIMEOUT).unwrap();
        // The worker now holds the last reference, so the wrapper is dropped there.
        drop(wrapper);
        go_on_tx.send(()).unwrap();

        assert_eq!(closed_rx.recv_timeout(TIMEOUT), Ok(true));
    }

    #[test]
    fn the_last_instance_closes_cleanly_after_one_closed_with_a_task_queued() {
        let (open, open_thread) = close_an_instance_with_a_task_queued::<1>();
        drop(open);
        drop(open_thread);
    }
}
