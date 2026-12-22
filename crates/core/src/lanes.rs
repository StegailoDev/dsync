//! The connections ("lanes") of one session.
//!
//! A session starts on one QUIC connection, which carries the control stream.
//! More connections can join it later (`T_JOIN` with the session id from
//! `T_HELLO_OK`); file data is spread over all of them. Each lane is its own
//! UDP flow or SSH session with its own congestion control, which matters on
//! networks that rate-limit every flow separately.
//!
//! A long transfer over UDP also gets lanes through SSH, because some networks
//! hold UDP back but not TCP. The sender tries them and stays with whichever is
//! faster ([`Lanes::choose_path`]). It does not use both at once: on a shared
//! link, the UDP flows would leave little to the SSH sessions.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;
use tokio::sync::mpsc;

pub type SessionId = [u8; 16];

/// How long lanes through SSH may take to get up to speed, and how long the
/// speed is then measured.
const WARM_UP: Duration = Duration::from_secs(4);
const TRIAL: Duration = Duration::from_secs(2);

struct Lane {
    conn: quinn::Connection,
    tunnel: bool,
    active: AtomicUsize,
}

#[derive(Default)]
struct Inner {
    lanes: Vec<Arc<Lane>>,
    watchers: Vec<mpsc::UnboundedSender<quinn::Connection>>,
    /// Use only lanes through SSH (`true`) or only the others (`false`).
    tunnels: Option<bool>,
}

pub struct Lanes {
    inner: Mutex<Inner>,
}

/// Counts a stream as active on its lane until dropped.
pub struct LaneGuard(Arc<Lane>);

impl Drop for LaneGuard {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Relaxed);
    }
}

impl Lanes {
    pub fn new(primary: quinn::Connection) -> Arc<Self> {
        let lanes = Arc::new(Self {
            inner: Mutex::new(Inner::default()),
        });
        lanes.add(primary);
        lanes
    }

    pub fn add(&self, conn: quinn::Connection) {
        let mut inner = self.inner.lock().expect("lanes lock");
        inner.watchers.retain(|w| w.send(conn.clone()).is_ok());
        inner.lanes.push(Arc::new(Lane {
            tunnel: crate::relay::is_pipe(&conn),
            conn,
            active: AtomicUsize::new(0),
        }));
    }

    /// The open lane with the fewest active streams.
    pub fn pick(&self) -> (quinn::Connection, LaneGuard) {
        let inner = self.inner.lock().expect("lanes lock");
        let lane = inner
            .lanes
            .iter()
            .filter(|l| l.conn.close_reason().is_none())
            // Any other open lane is still better than none.
            .min_by_key(|l| {
                let avoid = inner.tunnels.is_some_and(|t| t != l.tunnel);
                (avoid, l.active.load(Relaxed))
            })
            .unwrap_or(&inner.lanes[0])
            .clone();
        lane.active.fetch_add(1, Relaxed);
        (lane.conn.clone(), LaneGuard(lane))
    }

    /// Bytes sent so far, and the number of lanes through SSH.
    fn sent(&self) -> (u64, usize) {
        let inner = self.inner.lock().expect("lanes lock");
        let bytes = inner.lanes.iter().map(|l| l.conn.stats().udp_tx.bytes);
        (bytes.sum(), inner.lanes.iter().filter(|l| l.tunnel).count())
    }

    fn use_tunnels(&self, tunnels: bool) {
        self.inner.lock().expect("lanes lock").tunnels = Some(tunnels);
    }

    /// On a session over UDP: waits for lanes through SSH, tries them, and
    /// decides which to use from then on.
    pub async fn choose_path(&self) {
        const TICK: Duration = Duration::from_millis(250);
        if self.sent().1 > 0 {
            return;
        }
        self.use_tunnels(false);
        // Bytes sent at every tick of the last TRIAL.
        let mut samples = VecDeque::new();
        let over_udp = loop {
            let (bytes, tunnels) = self.sent();
            samples.push_back(bytes);
            if samples.len() as u32 > TRIAL.div_duration_f32(TICK) as u32 + 1 {
                samples.pop_front();
            }
            if tunnels > 0 {
                break bytes - samples[0];
            }
            tokio::time::sleep(TICK).await;
        };
        // The other sessions log in at about the same time.
        tokio::time::sleep(Duration::from_millis(500)).await;
        self.use_tunnels(true);
        tokio::time::sleep(WARM_UP).await;
        let start = self.sent().0;
        tokio::time::sleep(TRIAL).await;
        let over_ssh = self.sent().0 - start;
        self.use_tunnels(over_ssh > over_udp);
    }

    /// Every lane, present and future.
    pub fn watch(&self) -> mpsc::UnboundedReceiver<quinn::Connection> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut inner = self.inner.lock().expect("lanes lock");
        for lane in &inner.lanes {
            let _ = tx.send(lane.conn.clone());
        }
        inner.watchers.push(tx);
        rx
    }

    pub fn connections(&self) -> Vec<quinn::Connection> {
        let inner = self.inner.lock().expect("lanes lock");
        inner.lanes.iter().map(|l| l.conn.clone()).collect()
    }

    pub fn close_all(&self, reason: &[u8]) {
        for conn in self.connections() {
            conn.close(quinn::VarInt::from_u32(0), reason);
        }
        // No more lanes will be accepted or watched.
        self.inner.lock().expect("lanes lock").watchers.clear();
    }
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
