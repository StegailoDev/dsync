//! QUIC endpoints, certificates and certificate pinning.
//!
//! dsync never relies on a CA. A server presents a self-signed certificate and
//! the client accepts it only if the BLAKE3 hash of the certificate matches a
//! fingerprint it learned out of band (over SSH, from the command line, or
//! from its known-hosts file on first use). The TLS 1.3 handshake signature is
//! still verified against that certificate, so a peer replaying the public
//! certificate without the private key is rejected.

use crate::error::{Context, Result};
use crate::proto::ALPN;
use crate::wire::hex;
use crate::{err, gone};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use std::net::{IpAddr, Ipv6Addr, SocketAddr, TcpListener, UdpSocket};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const SERVER_NAME: &str = "dsync";

pub type Fingerprint = [u8; 32];

pub struct Identity {
    pub cert: CertificateDer<'static>,
    pub key: Vec<u8>,
}

impl Identity {
    pub fn generate() -> Result<Self> {
        let certified = rcgen::generate_simple_self_signed(vec![SERVER_NAME.to_string()])?;
        Ok(Self {
            cert: certified.cert.der().clone(),
            key: certified.key_pair.serialize_der(),
        })
    }

    /// Loads `cert.der`/`key.der` from `dir`, creating them on first use.
    pub fn load_or_create(dir: &Path) -> Result<Self> {
        let cert_path = dir.join("cert.der");
        let key_path = dir.join("key.der");
        if cert_path.is_file() && key_path.is_file() {
            return Ok(Self {
                cert: CertificateDer::from(std::fs::read(&cert_path)?),
                key: std::fs::read(&key_path)?,
            });
        }
        std::fs::create_dir_all(dir).with_ctx(|| format!("cannot create {}", dir.display()))?;
        let identity = Self::generate()?;
        std::fs::write(&cert_path, identity.cert.as_ref())?;
        write_private(&key_path, &identity.key)?;
        Ok(identity)
    }

    pub fn fingerprint(&self) -> Fingerprint {
        fingerprint(&self.cert)
    }
}

#[cfg(unix)]
fn write_private(path: &Path, data: &[u8]) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    f.write_all(data)?;
    Ok(())
}

#[cfg(not(unix))]
fn write_private(path: &Path, data: &[u8]) -> Result<()> {
    std::fs::write(path, data)?;
    Ok(())
}

pub fn fingerprint(cert: &CertificateDer<'_>) -> Fingerprint {
    *blake3::hash(cert.as_ref()).as_bytes()
}

// ring keeps the build free of cmake/NASM; post-quantum key exchange is not
// needed for session keys that are discarded after one transfer.
#[allow(deprecated)]
pub fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Congestion {
    Cubic,
    Bbr,
}

/// `tunnel` selects settings for QUIC carried inside SSH or TCP: large
/// datagrams and no path MTU discovery (the pipe has no MTU and never drops).
pub fn transport_config(cc: Congestion, tunnel: bool) -> quinn::TransportConfig {
    let mut t = quinn::TransportConfig::default();
    // Per connection, sized for ~100 ms RTT at ~600 Mbit/s; a session runs
    // several connections, so the totals scale with them. Memory is only
    // used for data actually buffered, not reserved up front.
    t.stream_receive_window(quinn::VarInt::from_u32(8 << 20));
    t.receive_window(quinn::VarInt::from_u32(16 << 20));
    t.send_window(crate::lanes::WINDOW.0);
    t.max_concurrent_uni_streams(quinn::VarInt::from_u32(256));
    t.max_concurrent_bidi_streams(quinn::VarInt::from_u32(4));
    t.keep_alive_interval(Some(Duration::from_secs(5)));
    t.max_idle_timeout(Some(
        quinn::IdleTimeout::try_from(Duration::from_secs(60)).expect("valid idle timeout"),
    ));
    t.initial_rtt(Duration::from_millis(100));
    // The usual acknowledgement of every other packet takes both sides a good part of
    // their processor time.
    let mut acks = quinn::AckFrequencyConfig::default();
    acks.ack_eliciting_threshold(quinn::VarInt::from_u32(10));
    // For the last ones of a burst. Waiting longer slows the start down.
    acks.max_ack_delay(Some(Duration::from_millis(2)));
    t.ack_frequency_config(Some(acks));
    if tunnel {
        t.initial_mtu(crate::relay::TUNNEL_MTU);
        t.mtu_discovery_config(None);
        // The pipe never drops packets and its backpressure sets the rate;
        // the window only bounds how much is queued inside it.
        t.send_window(TUNNEL_WINDOW);
        t.congestion_controller_factory(Arc::new(FixedWindow(TUNNEL_WINDOW)));
        return t;
    }
    match cc {
        Congestion::Cubic => {
            let mut cubic = quinn::congestion::CubicConfig::default();
            cubic.initial_window(INITIAL_WINDOW);
            t.congestion_controller_factory(Arc::new(cubic));
        }
        Congestion::Bbr => {
            t.congestion_controller_factory(Arc::new(quinn::congestion::BbrConfig::default()));
        }
    }
    t
}

/// Bytes on the way in one tunnel. Kept in memory until they arrive, so not
/// more than a connection can use: OpenSSH has at most 2 MB on the way.
const TUNNEL_WINDOW: u64 = 4 << 20;

/// Bytes sent before the first answer, spread over a round trip. The usual 14 KB
/// cost several more round trips until lists and signatures are through.
const INITIAL_WINDOW: u64 = 64 << 10;

/// Congestion "controller" with a constant window, for reliable pipes.
#[derive(Clone, Debug)]
struct FixedWindow(u64);

impl quinn::congestion::ControllerFactory for FixedWindow {
    fn build(
        self: Arc<Self>,
        _now: std::time::Instant,
        _mtu: u16,
    ) -> Box<dyn quinn::congestion::Controller> {
        Box::new((*self).clone())
    }
}

impl quinn::congestion::Controller for FixedWindow {
    fn on_congestion_event(
        &mut self,
        _: std::time::Instant,
        _: std::time::Instant,
        _: bool,
        _: u64,
    ) {
    }
    fn on_mtu_update(&mut self, _: u16) {}
    fn window(&self) -> u64 {
        self.0
    }
    fn clone_box(&self) -> Box<dyn quinn::congestion::Controller> {
        Box::new(self.clone())
    }
    fn initial_window(&self) -> u64 {
        self.0
    }
    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any> {
        self
    }
}

pub fn server_config(
    identity: &Identity,
    cc: Congestion,
    tunnel: bool,
) -> Result<quinn::ServerConfig> {
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(identity.key.clone()));
    let mut tls = rustls::ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(vec![identity.cert.clone()], key)?;
    tls.alpn_protocols = vec![ALPN.to_vec()];
    tls.max_early_data_size = 0;
    let quic = QuicServerConfig::try_from(tls)?;
    let mut cfg = quinn::ServerConfig::with_crypto(Arc::new(quic));
    cfg.transport_config(Arc::new(transport_config(cc, tunnel)));
    Ok(cfg)
}

/// Certificate verifier that pins one fingerprint, or records the first one
/// seen when no fingerprint is known yet (trust on first use).
#[derive(Debug)]
pub struct PinnedVerifier {
    expected: Option<Fingerprint>,
    seen: Mutex<Option<Fingerprint>>,
    provider: Arc<CryptoProvider>,
}

impl PinnedVerifier {
    pub fn new(expected: Option<Fingerprint>) -> Arc<Self> {
        Arc::new(Self {
            expected,
            seen: Mutex::new(None),
            provider: provider(),
        })
    }

    pub fn seen(&self) -> Option<Fingerprint> {
        *self.seen.lock().expect("verifier lock")
    }
}

impl ServerCertVerifier for PinnedVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let fp = fingerprint(end_entity);
        *self.seen.lock().expect("verifier lock") = Some(fp);
        match self.expected {
            Some(expected) if expected != fp => Err(rustls::Error::General(format!(
                "server certificate fingerprint {} does not match the expected {}",
                hex(&fp),
                hex(&expected)
            ))),
            _ => Ok(ServerCertVerified::assertion()),
        }
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General("TLS 1.2 is not supported".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

pub fn client_config(
    verifier: Arc<PinnedVerifier>,
    cc: Congestion,
    tunnel: bool,
) -> Result<quinn::ClientConfig> {
    let mut tls = rustls::ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let quic = QuicClientConfig::try_from(tls)?;
    let mut cfg = quinn::ClientConfig::new(Arc::new(quic));
    cfg.transport_config(Arc::new(transport_config(cc, tunnel)));
    Ok(cfg)
}

/// Endpoint on top of an SSH pipe (see `relay`).
pub fn pipe_endpoint(
    socket: Arc<crate::relay::PipeSocket>,
    server: Option<quinn::ServerConfig>,
) -> Result<quinn::Endpoint> {
    let mut cfg = quinn::EndpointConfig::default();
    cfg.max_udp_payload_size(65_527)?;
    Ok(quinn::Endpoint::new_with_abstract_socket(
        cfg,
        server,
        socket,
        Arc::new(quinn::TokioRuntime),
    )?)
}

/// Creates a UDP socket with enlarged kernel buffers (best effort).
fn udp_socket(addr: SocketAddr) -> Result<UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
    if addr.is_ipv6() {
        let _ = socket.set_only_v6(false);
    }
    for size in [8 << 20, 4 << 20, 2 << 20, 1 << 20] {
        if socket.set_recv_buffer_size(size).is_ok() {
            break;
        }
    }
    for size in [8 << 20, 4 << 20, 2 << 20, 1 << 20] {
        if socket.set_send_buffer_size(size).is_ok() {
            break;
        }
    }
    #[cfg(target_os = "linux")]
    force_buffers(&socket);
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

/// Linux caps socket buffers at net.core.{r,w}mem_max (often 208 KiB), which
/// is too small for fast long-distance links. Processes with CAP_NET_ADMIN
/// (e.g. root) may exceed the cap for their own socket; others keep the
/// capped size.
#[cfg(target_os = "linux")]
fn force_buffers(socket: &socket2::Socket) {
    use std::os::fd::AsRawFd;
    let size: libc::c_int = 8 << 20;
    for opt in [libc::SO_RCVBUFFORCE, libc::SO_SNDBUFFORCE] {
        // SAFETY: valid fd and a properly sized c_int option value.
        unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::SOL_SOCKET,
                opt,
                (&size as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
}

pub fn endpoint(bind: SocketAddr, server: Option<quinn::ServerConfig>) -> Result<quinn::Endpoint> {
    let socket = udp_socket(bind).with_ctx(|| format!("cannot bind UDP {bind}"))?;
    Ok(quinn::Endpoint::new(
        quinn::EndpointConfig::default(),
        server,
        socket,
        runtime(),
    )?)
}

fn runtime() -> Arc<dyn quinn::Runtime> {
    #[cfg(target_os = "linux")]
    return Arc::new(crate::udp::LeanRuntime);
    #[cfg(not(target_os = "linux"))]
    Arc::new(quinn::TokioRuntime)
}

/// Binds a free port of `ports` (dual-stack where possible), if possible one
/// that is also free for TCP.
pub fn bind_server(
    ports: (u16, u16),
    server: quinn::ServerConfig,
) -> Result<(quinn::Endpoint, Option<TcpListener>)> {
    let mut udp_only = None;
    let mut last = None;
    for port in ports.0..=ports.1 {
        for ip in [
            IpAddr::V6(Ipv6Addr::UNSPECIFIED),
            IpAddr::from([0, 0, 0, 0]),
        ] {
            match endpoint(SocketAddr::new(ip, port), Some(server.clone())) {
                Ok(e) => {
                    if let Ok(tcp) = tcp_listener(e.local_addr()?.port()) {
                        return Ok((e, Some(tcp)));
                    }
                    udp_only.get_or_insert(e);
                    break;
                }
                Err(e) => last = Some(e),
            }
        }
    }
    match (udp_only, last) {
        (Some(e), _) => Ok((e, None)),
        (None, e) => Err(e.unwrap_or_else(|| err!("empty port range"))),
    }
}

/// Listens for TCP connections, dual-stack where possible.
fn tcp_listener(port: u16) -> Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let bind = |ip: IpAddr| -> std::io::Result<TcpListener> {
        let addr = SocketAddr::new(ip, port);
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
        if ip.is_ipv6() {
            socket.set_only_v6(false)?;
        }
        // The last server's connections may block the port for a minute. (On
        // Windows they do not, and the option means something else.)
        #[cfg(unix)]
        socket.set_reuse_address(true)?;
        socket.bind(&addr.into())?;
        socket.listen(64)?;
        Ok(socket.into())
    };
    Ok(bind(Ipv6Addr::UNSPECIFIED.into()).or_else(|_| bind([0, 0, 0, 0].into()))?)
}

/// Connects from a fresh UDP socket (each connection is its own flow).
pub async fn connect(
    addr: SocketAddr,
    expected: Option<Fingerprint>,
    cc: Congestion,
    timeout: Duration,
) -> Result<(quinn::Endpoint, quinn::Connection, Option<Fingerprint>)> {
    let bind: SocketAddr = if addr.is_ipv6() {
        "[::]:0".parse()?
    } else {
        "0.0.0.0:0".parse()?
    };
    let endpoint = endpoint(bind, None)?;
    connect_on(endpoint, addr, expected, cc, false, timeout).await
}

pub async fn connect_on(
    endpoint: quinn::Endpoint,
    addr: SocketAddr,
    expected: Option<Fingerprint>,
    cc: Congestion,
    tunnel: bool,
    timeout: Duration,
) -> Result<(quinn::Endpoint, quinn::Connection, Option<Fingerprint>)> {
    let verifier = PinnedVerifier::new(expected);
    let cfg = client_config(verifier.clone(), cc, tunnel)?;
    let connecting = endpoint.connect_with(cfg, addr, SERVER_NAME)?;
    let conn = match tokio::time::timeout(timeout, connecting).await {
        Ok(Ok(conn)) => conn,
        Ok(Err(e)) => return Err(gone!("cannot connect to {addr}: {e}")),
        Err(_) => {
            let e = gone!("cannot connect to {addr}: no answer over UDP");
            return Err(e.hint("does a firewall block UDP to that port?"));
        }
    };
    Ok((endpoint, conn, verifier.seen()))
}

pub fn parse_fingerprint(s: &str) -> Result<Fingerprint> {
    let s = s.trim().trim_start_matches("blake3:");
    let bytes = crate::wire::unhex(s)?;
    bytes
        .try_into()
        .map_err(|_| err!("fingerprint must be 32 bytes (64 hex characters)"))
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    use ring::rand::SecureRandom;
    let mut out = [0u8; N];
    ring::rand::SystemRandom::new()
        .fill(&mut out)
        .map_err(|_| err!("system random generator failed"))?;
    Ok(out)
}
