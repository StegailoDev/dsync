//! The connections ("lanes") of one session.
//!
//! A session starts on one QUIC connection, which carries the control stream.
//! More connections can join it later (`T_JOIN` with the session id from
//! `T_HELLO_OK`); file data is spread over all of them. Each lane is its own
//! UDP flow, TCP connection or SSH session with its own congestion control,
//! which matters on networks that rate-limit every flow separately.
//!
//! A long transfer over UDP also gets lanes through TCP or SSH ("tunnels"),
//! because some networks hold UDP back but not TCP. The sender tries them and
//! stays with whichever is faster ([`Lanes::choose_path`]). It does not use
//! both at once: on a shared link, the UDP flows would leave little to TCP.

use crate::error::Error;
use crate::tasks;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};

pub type SessionId = [u8; 16];

/// How long tunnels may take to get up to speed, and how long the
/// speed is then measured.
/// Codes for closing a connection after an error, whose message is the reason, or
/// [`Error::to_text`].
const FAILED: u32 = 2;
const FAILED_WITH: u32 = 3;
const WARM_UP: Duration = Duration::from_secs(4);
const TRIAL: Duration = Duration::from_secs(2);
/// How long streams may take to finish on lanes that are no longer used.
const FINISH: Duration = Duration::from_millis(if cfg!(test) { 1 } else { 3000 });

const TICK: Duration = Duration::from_millis(100);

/// The most bytes sent within a second, from one sample every `TICK`.
#[derive(Default)]
struct Speed {
    samples: VecDeque<u64>,
    best: u64,
}

impl Speed {
    fn sample(&mut self, total: u64) {
        self.samples.push_back(total);
        if self.samples.len() > 10 {
            let before = self.samples.pop_front().expect("samples");
            self.best = self.best.max(total - before);
        }
    }
}

struct Lane {
    conn: quinn::Connection,
    /// If a broken connection is down to one handle after another was dropped,
    /// quinn forgets why it broke and says that it was closed here.
    _spare: quinn::Connection,
    tunnel: bool,
    streams: Mutex<Streams>,
}

#[derive(Default)]
struct Streams {
    active: usize,
    /// How many of them had their slot given to other lanes.
    replaced: usize,
}

#[derive(Default)]
struct Inner {
    lanes: Vec<Arc<Lane>>,
    watchers: Vec<mpsc::UnboundedSender<quinn::Connection>>,
    /// Use only tunnels (`true`) or only the other lanes (`false`).
    tunnels: Option<bool>,
}

pub struct Lanes {
    inner: Mutex<Inner>,
    /// Limits the number of streams at a time. Empty until permits are added.
    pub slots: Arc<Semaphore>,
    has_slots: AtomicBool,
    /// The kind of lanes (`Inner::tunnels`) that streams have to move to.
    move_to: watch::Sender<Option<bool>>,
}

/// Counts a stream with a slot as active on its lane until dropped.
pub struct LaneGuard {
    lane: Arc<Lane>,
    slot: Option<OwnedSemaphorePermit>,
}

impl LaneGuard {
    pub fn conn(&self) -> &quinn::Connection {
        &self.lane.conn
    }

    pub fn tunnel(&self) -> bool {
        self.lane.tunnel
    }
}

impl Drop for LaneGuard {
    fn drop(&mut self) {
        let Some(slot) = self.slot.take() else {
            return;
        };
        let mut streams = self.lane.streams.lock().expect("streams lock");
        streams.active -= 1;
        if streams.replaced > 0 {
            streams.replaced -= 1;
            slot.forget();
        }
    }
}

impl Lanes {
    pub fn new(primary: quinn::Connection) -> Arc<Self> {
        crate::session::GATHER.store(true, Relaxed);
        let lanes = Arc::new(Self {
            inner: Mutex::new(Inner::default()),
            slots: Arc::new(Semaphore::new(0)),
            has_slots: AtomicBool::new(false),
            move_to: watch::Sender::new(None),
        });
        lanes.add(primary);
        lanes
    }

    /// Allows streams, `count` at a time. Only the first call has an effect.
    pub fn allow(&self, count: usize) {
        if !self.has_slots.swap(true, Relaxed) {
            self.slots.add_permits(count.max(1));
        }
    }

    pub fn add(&self, conn: quinn::Connection) {
        let mut inner = self.inner.lock().expect("lanes lock");
        inner.watchers.retain(|w| w.send(conn.clone()).is_ok());
        let lane = Arc::new(Lane {
            tunnel: crate::relay::is_pipe(&conn),
            _spare: conn.clone(),
            conn,
            streams: Mutex::default(),
        });
        tasks::spawn(fit_window(Arc::downgrade(&lane)));
        inner.lanes.push(lane);
    }

    /// The open lane with the fewest active streams, for one more.
    pub fn pick(&self, slot: Option<OwnedSemaphorePermit>) -> LaneGuard {
        let inner = self.inner.lock().expect("lanes lock");
        let lane = inner
            .lanes
            .iter()
            .filter(|l| l.conn.close_reason().is_none())
            // Any other open lane is still better than none.
            .min_by_key(|l| {
                let avoid = inner.tunnels.is_some_and(|t| t != l.tunnel);
                (avoid, l.streams.lock().expect("streams lock").active)
            })
            .unwrap_or(&inner.lanes[0])
            .clone();
        if slot.is_some() {
            lane.streams.lock().expect("streams lock").active += 1;
        }
        LaneGuard { lane, slot }
    }

    /// Returns when streams have to leave this kind of lane.
    pub async fn left(&self, tunnel: bool) {
        let mut move_to = self.move_to.subscribe();
        let _ = move_to.wait_for(|to| *to == Some(!tunnel)).await;
        let there = {
            let inner = self.inner.lock().expect("lanes lock");
            let mut lanes = inner.lanes.iter();
            lanes.any(|l| l.tunnel != tunnel && l.conn.close_reason().is_none())
        };
        if !there {
            std::future::pending::<()>().await;
        }
    }

    /// Bytes sent so far through tunnels or through the other lanes.
    pub fn sent(&self, tunnels: bool) -> u64 {
        let inner = self.inner.lock().expect("lanes lock");
        let lanes = inner.lanes.iter().filter(|l| l.tunnel == tunnels);
        lanes.map(|l| l.conn.stats().udp_tx.bytes).sum()
    }

    fn tunnels(&self) -> usize {
        let inner = self.inner.lock().expect("lanes lock");
        inner.lanes.iter().filter(|l| l.tunnel).count()
    }

    /// Starts new streams only on tunnels, or only on the other lanes. Those
    /// that are active elsewhere no longer count against the limit, and have to
    /// move if they do not finish soon.
    pub async fn change_to(&self, tunnels: bool) {
        self.move_to.send_replace(None);
        {
            let mut inner = self.inner.lock().expect("lanes lock");
            inner.tunnels = Some(tunnels);
            for lane in inner.lanes.iter().filter(|l| l.tunnel != tunnels) {
                let mut streams = lane.streams.lock().expect("streams lock");
                self.slots.add_permits(streams.active - streams.replaced);
                streams.replaced = streams.active;
            }
        }
        tokio::time::sleep(FINISH).await;
        self.move_to.send_replace(Some(tunnels));
    }

    /// On a session over UDP: waits for tunnels, tries them, and decides which
    /// lanes to use from then on. If UDP is as fast as the user allows, it stays.
    pub async fn choose_path(&self, limit: Option<u64>) {
        if self.tunnels() > 0 {
            return;
        }
        self.inner.lock().expect("lanes lock").tunnels = Some(false);
        let mut over_udp = Speed::default();
        // Tunnels open at about the same time, so wait for all of them.
        let (mut tunnels, mut ticks) = (0, 0);
        while tunnels == 0 || ticks < 4 {
            tokio::time::sleep(TICK).await;
            over_udp.sample(self.sent(false));
            ticks += 1;
            if self.tunnels() != tunnels {
                (tunnels, ticks) = (self.tunnels(), 0);
            }
        }
        if limit.is_some_and(|limit| over_udp.best as f64 >= 0.9 * limit as f64) {
            return;
        }
        self.change_to(true).await;
        tokio::time::sleep(WARM_UP - FINISH).await;
        let mut over_tunnels = Speed::default();
        let end = Instant::now() + TRIAL;
        while Instant::now() < end {
            over_tunnels.sample(self.sent(true));
            tokio::time::sleep(TICK).await;
        }
        if over_tunnels.best <= over_udp.best {
            self.change_to(false).await;
        }
    }

    /// Every lane, present and future.
    pub fn watch(&self) -> mpsc::UnboundedReceiver<quinn::Connection> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut inner = self.inner.lock().expect("lanes lock");
        for lane in &inner.lanes {
            let _ = tx.send(lane.conn.clone());
        }
        inner.watchers.retain(|w| !w.is_closed());
        inner.watchers.push(tx);
        rx
    }

    pub fn connections(&self) -> Vec<quinn::Connection> {
        let inner = self.inner.lock().expect("lanes lock");
        inner.lanes.iter().map(|l| l.conn.clone()).collect()
    }

    pub fn close_all(&self, reason: &[u8]) {
        self.close(0, reason);
    }

    /// Ends the session and tells the other side why. Version 0.3 shows this to
    /// the user as it is.
    pub fn fail(&self, e: &Error, structured: bool) {
        match structured {
            true => self.close(FAILED_WITH, e.to_text().as_bytes()),
            false => self.close(FAILED, e.message().as_bytes()),
        }
    }

    /// What the other side said when it failed.
    pub fn why_failed(&self) -> Option<Error> {
        let reasons = self.connections().into_iter().map(|c| c.close_reason());
        reasons.flatten().find_map(|reason| match reason {
            quinn::ConnectionError::ApplicationClosed(close)
                if close.error_code == quinn::VarInt::from_u32(FAILED_WITH) =>
            {
                Some(Error::from_text(&String::from_utf8_lossy(&close.reason)))
            }
            _ => None,
        })
    }

    fn close(&self, code: u32, reason: &[u8]) {
        for conn in self.connections() {
            conn.close(quinn::VarInt::from_u32(code), reason);
        }
        // No more lanes will be accepted or watched.
        self.inner.lock().expect("lanes lock").watchers.clear();
    }
}

/// The least and the most that is kept in memory until it has arrived.
pub const WINDOW: (u64, u64) = (1 << 20, 8 << 20);

/// Keeps no more on the way than the path can carry. More would only wait in some queue,
/// and take memory here for that time.
async fn fit_window(lane: Weak<Lane>) {
    const EVERY: Duration = Duration::from_millis(25);
    const IDLE: Duration = Duration::from_millis(500);
    // The usual jitter of a path and of the threads.
    const SLACK: Duration = Duration::from_millis(10);
    let mut fastest = Duration::MAX;
    let mut wait = EVERY;
    let (mut window, mut sent, mut at) = (WINDOW.0, 0, Instant::now());
    loop {
        tokio::time::sleep(wait).await;
        // Nobody else needs it if this fails.
        let Some(lane) = lane.upgrade() else { return };
        if lane.conn.close_reason().is_some() {
            return;
        }
        let stats = lane.conn.stats();
        let (now, total) = (Instant::now(), stats.udp_tx.bytes);
        let rate = (total - sent) as f64 / (now - at).as_secs_f64();
        (sent, at) = (total, now);
        // Nothing to learn from an idle one.
        if rate < 1e5 {
            wait = (wait * 2).min(IDLE);
            continue;
        }
        wait = EVERY.max(stats.path.rtt / 4);
        fastest = fastest.min(stats.path.rtt);
        let needed = 3.0 * rate * (fastest + SLACK).as_secs_f64();
        let wanted = (needed as u64).clamp(WINDOW.0, WINDOW.1);
        // Slowly down, as the rate varies.
        let next = wanted.max(window - window / 16);
        if next != window {
            window = next;
            lane.conn.set_send_window(window);
        }
    }
}

/// The result of whichever ends first.
pub async fn first<T>(a: impl Future<Output = T>, b: impl Future<Output = T>) -> T {
    let (mut a, mut b) = (std::pin::pin!(a), std::pin::pin!(b));
    std::future::poll_fn(|cx| match a.as_mut().poll(cx) {
        Poll::Ready(v) => Poll::Ready(v),
        Poll::Pending => b.as_mut().poll(cx),
    })
    .await
}

fn registry() -> &'static Mutex<HashMap<SessionId, Weak<Lanes>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<SessionId, Weak<Lanes>>>> = OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

/// Makes a server-side session joinable until the returned guard is dropped.
pub fn register(id: SessionId, lanes: &Arc<Lanes>) -> Registration {
    let mut map = registry().lock().expect("registry lock");
    map.retain(|_, l| l.strong_count() > 0);
    map.insert(id, Arc::downgrade(lanes));
    Registration(id)
}

pub fn lookup(id: &SessionId) -> Option<Arc<Lanes>> {
    registry().lock().expect("registry lock").get(id)?.upgrade()
}

pub struct Registration(SessionId);

impl Drop for Registration {
    fn drop(&mut self) {
        registry().lock().expect("registry lock").remove(&self.0);
    }
}
