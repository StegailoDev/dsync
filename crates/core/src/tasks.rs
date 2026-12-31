//! Everything that runs because of one call, so that it ends with that call.
//!
//! A call has a scope, which all of its tasks and threads belong to. When the call
//! ends, is cancelled or is dropped, the tasks are stopped, blocking work notices
//! it at the next [`check`], and what has to be undone is undone. Whoever waits
//! for the call only gets its result after all of that.

use crate::error::Result;
use crate::lanes::first;
use crate::{Error, ErrorKind, err};
use std::collections::HashMap;
use std::fmt;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::runtime;
use tokio::sync::Notify;
use tokio::task::{AbortHandle, JoinError, JoinHandle, JoinSet};

/// How long to wait for blocking work. All of it should notice much earlier, but
/// a disk that does not answer must not keep the caller forever.
const PATIENCE: Duration = Duration::from_secs(60);
/// How long undoing something may take, such as when the network is gone.
const UNDOING: Duration = Duration::from_secs(20);

tokio::task_local! {
    static SCOPE: Arc<Scope>;
}

type Work<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Stops what was started with a [`Config`](crate::Config), from any thread.
///
/// A call that is cancelled returns an error of the kind
/// [`Cancelled`](ErrorKind::Cancelled) once nothing of it is running any more and
/// its temporary files are gone, except those that a later transfer can continue.
///
/// Clones belong together, also those in clones of a `Config`. Once cancelled,
/// they stay so: the next transfer needs a new one.
///
/// ```no_run
/// # async fn f() {
/// let cfg = dsync::Config::default();
/// let cancel = cfg.cancel.clone();
/// tokio::spawn(async move {
///     tokio::time::sleep(std::time::Duration::from_secs(60)).await;
///     cancel.cancel();
/// });
/// let result = dsync::sync_async("data/", "backup@host:data", &cfg).await;
/// if result.is_err_and(|e| e.kind() == dsync::ErrorKind::Cancelled) {
///     println!("it took too long");
/// }
/// # }
/// ```
#[derive(Clone, Default)]
pub struct Cancel(Arc<Signal>);

#[derive(Default)]
struct Signal {
    is_set: AtomicBool,
    changed: Notify,
}

impl Cancel {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns at once. The call that is cancelled tells when it is over.
    pub fn cancel(&self) {
        self.0.is_set.store(true, SeqCst);
        self.0.changed.notify_waiters();
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.is_set.load(SeqCst)
    }

    async fn cancelled(&self) {
        let mut changed = std::pin::pin!(self.0.changed.notified());
        changed.as_mut().enable();
        if !self.is_cancelled() {
            changed.await;
        }
    }
}

impl fmt::Debug for Cancel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Cancel({})", self.is_cancelled())
    }
}

fn cancelled() -> crate::error::Error {
    err!("cancelled").of(ErrorKind::Cancelled)
}

#[derive(Default)]
pub struct Scope {
    cancel: Cancel,
    stopped: AtomicBool,
    running: Mutex<Running>,
    /// Nothing is running any more.
    idle: Notify,
    later: Mutex<Vec<Work<()>>>,
}

#[derive(Default)]
struct Running {
    next: u64,
    /// With a way to stop them, if they may be.
    tasks: HashMap<u64, Option<AbortHandle>>,
}

impl Scope {
    fn running(&self) -> MutexGuard<'_, Running> {
        self.running.lock().expect("tasks lock")
    }

    fn enter(self: &Arc<Self>) -> Member {
        let mut running = self.running();
        running.next += 1;
        let id = running.next;
        running.tasks.insert(id, None);
        Member {
            scope: self.clone(),
            id,
        }
    }

    fn may_be_stopped(&self, id: u64, handle: AbortHandle) {
        let mut running = self.running();
        if self.stopped.load(SeqCst) {
            handle.abort();
        } else if let Some(slot) = running.tasks.get_mut(&id) {
            *slot = Some(handle);
        }
    }

    fn is_stopped(&self) -> bool {
        self.stopped.load(SeqCst) || self.cancel.is_cancelled()
    }

    fn stop(&self) {
        let handles: Vec<_> = {
            let mut running = self.running();
            self.stopped.store(true, SeqCst);
            running
                .tasks
                .values_mut()
                .filter_map(Option::take)
                .collect()
        };
        handles.iter().for_each(AbortHandle::abort);
    }

    async fn wait(&self) {
        loop {
            let mut idle = std::pin::pin!(self.idle.notified());
            idle.as_mut().enable();
            if self.running().tasks.is_empty() {
                return;
            }
            idle.await;
        }
    }

    /// Ends everything.
    async fn finish(self: Arc<Self>) {
        self.stop();
        let _ = tokio::time::timeout(PATIENCE, self.wait()).await;
        let mut undoing = JoinSet::new();
        let undo = async {
            loop {
                let later = std::mem::take(&mut *self.later.lock().expect("later lock"));
                later.into_iter().for_each(|work| {
                    undoing.spawn(work);
                });
                if undoing.join_next().await.is_none() {
                    return;
                }
            }
        };
        let _ = tokio::time::timeout(UNDOING, undo).await;
    }
}

/// Something that runs in a scope.
struct Member {
    scope: Arc<Scope>,
    id: u64,
}

impl Drop for Member {
    fn drop(&mut self) {
        let mut running = self.scope.running();
        running.tasks.remove(&self.id);
        if running.tasks.is_empty() {
            drop(running);
            self.scope.idle.notify_waiters();
        }
    }
}

/// Ends a scope, also if whoever waits for it does not do so any more.
struct End {
    scope: Option<Arc<Scope>>,
    runtime: runtime::Handle,
    /// The scope that this one is in waits for it.
    outer: Option<Member>,
}

impl End {
    fn start(&mut self) -> Option<JoinHandle<()>> {
        let (scope, outer) = (self.scope.take()?, self.outer.take());
        Some(self.runtime.spawn(async move {
            scope.finish().await;
            drop(outer);
        }))
    }
}

impl Drop for End {
    fn drop(&mut self) {
        self.start();
    }
}

/// Does something in a scope of its own.
pub async fn run<T>(cancel: &Cancel, work: impl Future<Output = Result<T>>) -> Result<T> {
    if cancel.is_cancelled() {
        return Err(cancelled());
    }
    let scope = Arc::new(Scope {
        cancel: cancel.clone(),
        ..Scope::default()
    });
    let mut end = End {
        scope: Some(scope.clone()),
        runtime: runtime::Handle::current(),
        outer: current().map(|outer| outer.enter()),
    };
    let work = Box::pin(work);
    let result = {
        let interrupted = async {
            cancel.cancelled().await;
            Err(cancelled())
        };
        first(interrupted, SCOPE.scope(scope, work)).await
    };
    if let Some(ended) = end.start() {
        let _ = ended.await;
    }
    // Whatever else failed because of it.
    result.map_err(|e| match cancel.is_cancelled() {
        true => cancelled(),
        false => e,
    })
}

/// The same for callers of the library.
pub async fn call<T>(
    cancel: &Cancel,
    work: impl Future<Output = Result<T>>,
) -> std::result::Result<T, Error> {
    Ok(run(cancel, work).await?)
}

/// The scope of whoever asks. Threads have to be told about it, see [`within`].
pub fn current() -> Option<Arc<Scope>> {
    SCOPE.try_with(Arc::clone).ok()
}

/// Does something on another thread for a scope.
pub fn within<T>(scope: Option<Arc<Scope>>, work: impl FnOnce() -> T) -> T {
    match scope {
        Some(scope) => SCOPE.sync_scope(scope, work),
        None => work(),
    }
}

/// Fails if the work is of no use any more. For loops that take long.
pub fn check() -> Result<()> {
    match SCOPE.try_with(|scope| scope.is_stopped()) {
        Ok(true) => Err(cancelled()),
        _ => Ok(()),
    }
}

/// The same for functions that read files.
pub fn check_io() -> std::io::Result<()> {
    check().map_err(|e| std::io::Error::other(Error::from(e)))
}

/// A task. If nobody wants a result that has to be dropped, such as an open file,
/// the scope waits until that has happened. So nothing done [`later`] may own a
/// task with such a result, which would wait for itself.
pub struct Task<T>(JoinHandle<(T, Option<Member>)>);

/// What a task ends with.
fn result<T>(value: T, member: Option<Member>) -> (T, Option<Member>) {
    (value, member.filter(|_| std::mem::needs_drop::<T>()))
}

impl<T> Task<T> {
    pub fn abort(&self) {
        self.0.abort();
    }

    pub fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

impl<T> Future for Task<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let result = Pin::new(&mut self.0).poll(cx);
        result.map(|result| result.map(|(value, _)| value))
    }
}

/// A future that belongs to a scope.
struct Tracked<T> {
    /// It is dropped in the scope as well, and before that is left.
    work: Option<Work<T>>,
    member: Option<Member>,
}

impl<T> Tracked<T> {
    fn poll_inner(&mut self, cx: &mut Context<'_>) -> Poll<(T, Option<Member>)> {
        let scope = self.member.as_ref().map(|m| m.scope.clone());
        let work = self.work.as_mut().expect("polled after its end");
        let polled = within(scope, || work.as_mut().poll(cx));
        polled.map(|value| {
            self.end();
            result(value, self.member.take())
        })
    }

    fn end(&mut self) {
        if let Some(work) = self.work.take() {
            let scope = self.member.as_ref().map(|m| m.scope.clone());
            within(scope, || drop(work));
        }
    }
}

impl<T> Drop for Tracked<T> {
    fn drop(&mut self) {
        self.end();
    }
}

impl<T> Future for Tracked<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        self.poll_inner(cx).map(|(value, _)| value)
    }
}

fn track<T: 'static>(work: impl Future<Output = T> + Send + 'static) -> Tracked<T> {
    Tracked {
        member: current().map(|scope| scope.enter()),
        work: Some(Box::pin(work)),
    }
}

/// A `JoinSet` whose tasks belong to the scope.
pub struct Set<T>(JoinSet<T>);

impl<T: Send + 'static> Set<T> {
    pub fn new() -> Self {
        Self(JoinSet::new())
    }

    pub fn spawn(&mut self, work: impl Future<Output = T> + Send + 'static) {
        self.0.spawn(track(work));
    }
}

impl<T> Deref for Set<T> {
    type Target = JoinSet<T>;

    fn deref(&self) -> &JoinSet<T> {
        &self.0
    }
}

impl<T> DerefMut for Set<T> {
    fn deref_mut(&mut self) -> &mut JoinSet<T> {
        &mut self.0
    }
}

/// Like `tokio::spawn`.
pub fn spawn<T: Send + 'static>(work: impl Future<Output = T> + Send + 'static) -> Task<T> {
    let mut work = track(work);
    let member = work.member.as_ref().map(|m| (m.scope.clone(), m.id));
    let task = tokio::spawn(std::future::poll_fn(move |cx| work.poll_inner(cx)));
    if let Some((scope, id)) = member {
        scope.may_be_stopped(id, task.abort_handle());
    }
    Task(task)
}

/// Like `tokio::task::spawn_blocking`. What takes long should [`check`] often.
pub fn spawn_blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Task<T> {
    let Some(scope) = current() else {
        return Task(tokio::task::spawn_blocking(|| (work(), None)));
    };
    let member = scope.enter();
    let id = member.id;
    // Dropped in this order if it never starts.
    let job = (work, member);
    let inner = scope.clone();
    let task = tokio::task::spawn_blocking(move || {
        let (work, member) = job;
        result(SCOPE.sync_scope(inner, work), Some(member))
    });
    scope.may_be_stopped(id, task.abort_handle());
    Task(task)
}

/// Starts something that is not stopped, but waited for.
pub fn surely<T: Send + 'static>(work: impl Future<Output = T> + Send + 'static) -> Task<T> {
    let member = current().map(|scope| scope.enter());
    Task(tokio::spawn(async move { result(work.await, member) }))
}

/// The same for whoever may be dropped after the runtime.
pub fn try_surely(work: impl Future<Output = ()> + Send + 'static) -> Option<Task<()>> {
    runtime::Handle::try_current().ok()?;
    Some(surely(work))
}

/// Does something after everything else in the scope has ended. Without a scope,
/// that is now.
pub fn later(work: impl Future<Output = ()> + Send + 'static) {
    match current() {
        Some(scope) => scope.later.lock().expect("later lock").push(Box::pin(work)),
        None => {
            if let Ok(runtime) = runtime::Handle::try_current() {
                runtime.spawn(work);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// Counts how many of it there are.
    struct Counted(Arc<AtomicUsize>);

    impl Counted {
        fn new(count: &Arc<AtomicUsize>) -> Self {
            count.fetch_add(1, SeqCst);
            Self(count.clone())
        }
    }

    impl Drop for Counted {
        fn drop(&mut self) {
            // Whoever does not wait for it would see it.
            std::thread::sleep(Duration::from_millis(20));
            self.0.fetch_sub(1, SeqCst);
        }
    }

    /// Starts tasks of every kind that would run forever.
    async fn busy(count: Arc<AtomicUsize>, undone: Arc<AtomicUsize>) -> Result<()> {
        let held = Counted::new(&count);
        spawn(async move {
            let _held = held;
            let inner = Counted::new(&_held.0);
            spawn(async move {
                let _inner = inner;
                std::future::pending::<()>().await;
            });
            std::future::pending::<()>().await;
        });
        let held = Counted::new(&count);
        spawn_blocking(move || {
            while check_io().is_ok() {
                std::thread::sleep(Duration::from_millis(1));
            }
            let e = crate::error::Error::from(check_io().unwrap_err());
            assert_eq!(e.kind(), ErrorKind::Cancelled);
            // Nobody takes it.
            held
        });
        let mut set = Set::new();
        let held = Counted::new(&count);
        set.spawn(async move {
            let _held = held;
            std::future::pending::<()>().await;
        });
        let running = count.clone();
        later(async move {
            // It is the last one.
            assert_eq!(running.load(SeqCst), 0);
            undone.fetch_add(1, SeqCst);
        });
        // Something done later may have tasks of its own, which can be over already.
        let over = spawn(async {});
        later(async move { over.await.unwrap() });
        surely(async { tokio::time::sleep(Duration::from_millis(150)).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(count.load(SeqCst), 4);
        std::future::pending().await
    }

    #[test]
    fn everything_ends() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(try_everything());
    }

    async fn try_everything() {
        let (count, undone) = (Arc::default(), Arc::default());
        let work = || {
            let (count, undone) = (Arc::clone(&count), Arc::clone(&undone));
            // Also in a scope inside of another one.
            async move { run(&Cancel::new(), busy(count, undone)).await }
        };
        let cancel = Cancel::new();
        let from_outside = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            from_outside.cancel();
        });
        let e = run(&cancel, work()).await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Cancelled);
        assert_eq!((count.load(SeqCst), undone.load(SeqCst)), (0, 1));
        assert!(run(&cancel, async { Ok(()) }).await.is_err());

        // Without anyone who waits.
        let limit = Duration::from_millis(80);
        let never = Cancel::new();
        assert!(
            tokio::time::timeout(limit, run(&never, work()))
                .await
                .is_err()
        );
        for _ in 0..200 {
            if undone.load(SeqCst) == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!((count.load(SeqCst), undone.load(SeqCst)), (0, 2));

        // After an error.
        let failing = run(&never, async {
            let held = Counted::new(&count);
            spawn_blocking(move || {
                while check().is_ok() {}
                drop(held);
            });
            Err::<(), _>(err!("no"))
        });
        assert_eq!(failing.await.unwrap_err().message(), "no");
        assert_eq!(count.load(SeqCst), 0);
    }
}
