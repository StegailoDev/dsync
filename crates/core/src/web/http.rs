//! A small HTTP client: connections are explicit, because downloads are about
//! using several of them.

use super::payload::Payload;
use crate::error::{Context, Error, Result};
use crate::tasks;
use crate::{ErrorKind, bail, err, transport};
use bytes::{Buf, Bytes};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::client::conn::{http1, http2};
use hyper::header::{HOST, HeaderValue, LOCATION, USER_AGENT};
use hyper::{Request, Response, StatusCode, Version};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::pki_types::ServerName;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::OnceCell;
use tokio_rustls::TlsConnector;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// UDP may be blocked, and there are other ways.
const QUIC_TIMEOUT: Duration = Duration::from_secs(3);
const ANSWER_TIMEOUT: Duration = Duration::from_secs(60);
/// Longest silence in the middle of a transfer.
pub const SILENCE: Duration = Duration::from_secs(30);
/// Head start of one address before the next one is tried as well.
const NEXT_ADDRESS: Duration = Duration::from_millis(250);
const REDIRECTS: usize = 10;
/// Flow control windows of HTTP/2, for long distances.
const WINDOW: u32 = 16 << 20;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Url {
    pub scheme: String,
    /// Name and password, decoded.
    pub user: Option<(String, String)>,
    pub host: String,
    pub port: u16,
    /// With the query, starts with `/`.
    pub path: String,
}

impl Url {
    pub fn parse(s: &str) -> Result<Self> {
        let (scheme, rest) = s.split_once("://").ok_or_else(|| err!("not a URL: {s}"))?;
        let scheme = scheme.to_ascii_lowercase();
        let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, path) = rest.split_at(end);
        let (user, address) = match authority.rsplit_once('@') {
            Some((user, address)) => {
                let (name, password) = user.split_once(':').unwrap_or((user, ""));
                (Some((decode(name), decode(password))), address)
            }
            None => (None, authority),
        };
        let (host, port) = crate::session::split_host_port(address)?;
        if host.is_empty() {
            bail!("no host in {s}");
        }
        let default = match scheme.as_str() {
            "http" => 80,
            "https" => 443,
            "ftp" => 21,
            _ => bail!("unknown kind of URL: {scheme}://"),
        };
        let path = path.split('#').next().unwrap_or_default();
        let mut path = encode_rest(path);
        if !path.starts_with('/') {
            path.insert(0, '/');
        }
        Ok(Self {
            scheme,
            user,
            host,
            port: port.unwrap_or(default),
            path,
        })
    }

    pub fn tls(&self) -> bool {
        self.scheme == "https"
    }

    /// Host and port, as in the `Host` header.
    pub fn authority(&self) -> String {
        let host = match self.host.contains(':') {
            true => format!("[{}]", self.host),
            false => self.host.clone(),
        };
        match (self.scheme.as_str(), self.port) {
            ("http", 80) | ("https", 443) => host,
            (_, port) => format!("{host}:{port}"),
        }
    }

    /// The header for name and password.
    pub fn authorization(&self) -> Option<(String, String)> {
        let (name, password) = self.user.as_ref()?;
        let value = base64(format!("{name}:{password}").as_bytes());
        Some(("authorization".into(), format!("Basic {value}")))
    }

    /// Last component of the path, decoded.
    pub fn file_name(&self) -> String {
        let path = self.path.split('?').next().unwrap_or_default();
        decode(path.rsplit('/').next().unwrap_or_default())
    }

    /// Follows a `Location` header.
    fn join(&self, location: &str) -> Result<Self> {
        if location.contains("://") {
            return Self::parse(location);
        }
        let base = format!("{}://{}", self.scheme, self.authority());
        if let Some(rest) = location.strip_prefix("//") {
            return Self::parse(&format!("{}://{rest}", self.scheme));
        }
        if location.starts_with('/') {
            return Self::parse(&format!("{base}{location}"));
        }
        let path = self.path.split('?').next().unwrap_or_default();
        let dir = path.rsplit_once('/').map_or("", |(dir, _)| dir);
        Self::parse(&format!("{base}{dir}/{location}"))
    }
}

/// Undoes `%20` and the like.
pub fn decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let hex = (b[i] == b'%')
            .then(|| s.get(i + 1..i + 3))
            .flatten()
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match hex {
            Some(byte) => {
                out.push(byte);
                i += 3;
            }
            None => {
                out.push(b[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Encodes what must not be in a URL, but leaves what is already encoded.
fn encode_rest(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'!'..=b'~' if !b"\"<>\\^`{|}".contains(&b) => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Protocol {
    Http1,
    Http2,
    /// Over QUIC, that is over UDP.
    Http3,
}

impl std::fmt::Display for Protocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Protocol::Http1 => "HTTP/1.1",
            Protocol::Http2 => "HTTP/2",
            Protocol::Http3 => "HTTP/3",
        })
    }
}

/// What a server answers with.
pub enum Body {
    Tcp(Incoming),
    Quic(Box<RequestStream>),
}

type RequestStream = h3::client::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>;
pub type Answer = Response<Body>;

/// Shared by all connections.
#[derive(Default)]
pub struct Client {
    tls: OnceCell<Arc<rustls::ClientConfig>>,
    quic: OnceCell<quinn::ClientConfig>,
    next_address: AtomicUsize,
}

/// One connection.
pub struct Conn {
    sender: Sender,
    pub protocol: Protocol,
    /// The server said that it will not answer again.
    closing: bool,
}

enum Sender {
    Http1(http1::SendRequest<Payload>),
    Http2(http2::SendRequest<Payload>),
    Http3(
        h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
        quinn::Connection,
    ),
}

impl Client {
    /// Connects to the server of a URL. With `protocol`, only that one will do.
    pub async fn connect(&self, url: &Url, protocol: Protocol) -> Result<Conn> {
        let connecting = self.connect_inner(url, protocol);
        tokio::time::timeout(CONNECT_TIMEOUT, connecting)
            .await
            .map_err(|_| err!("timed out"))
            .and_then(|r| r)
            .with_ctx(|| format!("cannot connect to {}", url.authority()))
            .map_err(|e| e.of(ErrorKind::Connection))
    }

    async fn connect_inner(&self, url: &Url, protocol: Protocol) -> Result<Conn> {
        if protocol == Protocol::Http3 {
            return self.connect_quic(url).await;
        }
        // Reading the certificates takes a while, so it is done meanwhile.
        let tls = async {
            match url.tls() {
                true => self.tls().await.map(Some),
                false => Ok(None),
            }
        };
        let (tcp, tls) = both(self.tcp(&url.host, url.port), tls).await;
        let (tcp, tls) = (tcp?, tls?);
        let Some(config) = tls else {
            return handshake(tcp, protocol).await;
        };
        let mut config = (*config).clone();
        config.alpn_protocols = match protocol {
            Protocol::Http1 => vec![b"http/1.1".to_vec()],
            _ => vec![b"h2".to_vec()],
        };
        let name = ServerName::try_from(url.host.clone())?;
        let stream = TlsConnector::from(Arc::new(config))
            .connect(name, tcp)
            .await?;
        let agreed = stream.get_ref().1.alpn_protocol() == Some(b"h2");
        if protocol == Protocol::Http2 && !agreed {
            bail!("the server does not support HTTP/2");
        }
        handshake(stream, protocol).await
    }

    async fn connect_quic(&self, url: &Url) -> Result<Conn> {
        if !url.tls() {
            bail!("HTTP/3 needs https://");
        }
        let config = self.quic.get_or_try_init(async || {
            let mut tls = (*self.tls().await?).clone();
            tls.alpn_protocols = vec![b"h3".to_vec()];
            let tls = quinn::crypto::rustls::QuicClientConfig::try_from(tls)?;
            let mut config = quinn::ClientConfig::new(Arc::new(tls));
            let transport = transport::transport_config(transport::Congestion::Cubic, false);
            config.transport_config(Arc::new(transport));
            Ok::<_, Error>(config)
        });
        let config = config.await?.clone();
        let host = (&url.host[..], url.port);
        let mut addresses: Vec<SocketAddr> = tokio::net::lookup_host(host).await?.collect();
        addresses.sort_by_key(|a| a.is_ipv6());
        let mut last = err!("no address for {}", url.host);
        for address in addresses {
            let bind = match address.is_ipv6() {
                true => "[::]:0",
                false => "0.0.0.0:0",
            };
            let endpoint = transport::endpoint(bind.parse()?, None)?;
            let connecting = endpoint.connect_with(config.clone(), address, &url.host)?;
            let conn = match tokio::time::timeout(QUIC_TIMEOUT, connecting).await {
                Ok(Ok(conn)) => conn,
                Ok(Err(e)) => {
                    last = e.into();
                    continue;
                }
                Err(_) => {
                    last = err!("no answer over UDP");
                    continue;
                }
            };
            let quic = h3_quinn::Connection::new(conn.clone());
            let (mut driver, sender) = h3::client::new(quic).await?;
            tokio::spawn(async move {
                std::future::poll_fn(|cx| driver.poll_close(cx)).await;
                drop(endpoint);
            });
            return Ok(Conn {
                sender: Sender::Http3(sender, conn),
                protocol: Protocol::Http3,
                closing: false,
            });
        }
        Err(last)
    }

    async fn tls(&self) -> Result<Arc<rustls::ClientConfig>> {
        let load = || async { tasks::spawn_blocking(tls_config).await? };
        self.tls.get_or_try_init(load).await.cloned()
    }

    /// Servers often have several addresses. Connections are spread over them,
    /// and those that do not answer do not hold up the others.
    pub async fn tcp(&self, host: &str, port: u16) -> Result<TcpStream> {
        let mut addresses: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await?.collect();
        addresses.sort_by_key(|a| a.is_ipv6());
        let v4 = addresses.iter().filter(|a| a.is_ipv4()).count();
        if v4 > 1 {
            addresses[..v4].rotate_left(self.next_address.fetch_add(1, Relaxed) % v4);
        }
        let mut tries = tokio::task::JoinSet::new();
        for (i, address) in addresses.into_iter().enumerate() {
            tries.spawn(async move {
                tokio::time::sleep(NEXT_ADDRESS * i as u32).await;
                TcpStream::connect(address).await
            });
        }
        let mut last = err!("no address for {host}");
        while let Some(result) = tries.join_next().await {
            match result? {
                Ok(stream) => {
                    stream.set_nodelay(true)?;
                    return Ok(stream);
                }
                Err(e) => last = Error::from(e),
            }
        }
        Err(last)
    }

    /// Requests a URL and follows redirects. `headers` are only sent to the host
    /// the first URL names. Returns where the answer came from.
    pub async fn get(
        &self,
        url: &Url,
        protocol: Protocol,
        headers: &[(String, String)],
    ) -> Result<(Url, Conn, Answer)> {
        let mut at = url.clone();
        for _ in 0..REDIRECTS {
            let mut conn = self.connect(&at, protocol).await?;
            let mut request = request("GET", &at);
            for (name, value) in headers {
                // Some of them may be secret.
                if name == "range" || at.host == url.host {
                    request = request.header(name, value);
                }
            }
            let response = conn.send(request.body(Payload::default())?).await?;
            let location = response.headers().get(LOCATION);
            match location.filter(|_| response.status().is_redirection()) {
                Some(location) => {
                    let next = at.join(location.to_str()?)?;
                    if at.tls() && !next.tls() {
                        bail!("refusing a redirect from https to {}://", next.scheme);
                    }
                    at = next;
                }
                None => return Ok((at, conn, response)),
            }
        }
        bail!("too many redirects")
    }
}

/// Polls two futures until both are done.
pub async fn both<A, B>(a: impl Future<Output = A>, b: impl Future<Output = B>) -> (A, B) {
    let (mut a, mut b) = (std::pin::pin!(a), std::pin::pin!(b));
    let (mut left, mut right) = (None, None);
    std::future::poll_fn(move |cx| {
        use std::task::Poll;
        if left.is_none() {
            if let Poll::Ready(v) = a.as_mut().poll(cx) {
                left = Some(v);
            }
        }
        if right.is_none() {
            if let Poll::Ready(v) = b.as_mut().poll(cx) {
                right = Some(v);
            }
        }
        match (left.take(), right.take()) {
            (Some(l), Some(r)) => Poll::Ready((l, r)),
            (l, r) => {
                (left, right) = (l, r);
                Poll::Pending
            }
        }
    })
    .await
}

/// Trusts what the system trusts, or else the usual authorities.
fn tls_config() -> Result<Arc<rustls::ClientConfig>> {
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    if roots.is_empty() {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    let config = rustls::ClientConfig::builder_with_provider(crate::transport::provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

async fn handshake<S>(stream: S, protocol: Protocol) -> Result<Conn>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let io = TokioIo::new(stream);
    let sender = match protocol {
        Protocol::Http1 => {
            let (sender, conn) = http1::Builder::new()
                .max_buf_size(512 << 10)
                .handshake(io)
                .await?;
            tokio::spawn(conn);
            Sender::Http1(sender)
        }
        _ => {
            let (sender, conn) = http2::Builder::new(TokioExecutor::new())
                .initial_stream_window_size(WINDOW)
                .initial_connection_window_size(2 * WINDOW)
                .max_frame_size(1 << 20)
                .handshake(io)
                .await?;
            tokio::spawn(conn);
            Sender::Http2(sender)
        }
    };
    Ok(Conn {
        sender,
        protocol,
        closing: false,
    })
}

impl Conn {
    pub async fn send(&mut self, mut request: Request<Payload>) -> Result<Answer> {
        let progress = request.body().progress();
        let answer = async {
            match &mut self.sender {
                Sender::Http1(s) => {
                    s.ready().await?;
                    let uri = request.uri();
                    let host = uri.authority().expect("absolute").as_str();
                    let host = HeaderValue::from_str(host)?;
                    let path = uri.path_and_query().expect("absolute").as_str();
                    *request.uri_mut() = path.parse()?;
                    request.headers_mut().insert(HOST, host);
                    Ok(s.send_request(request).await?.map(Body::Tcp))
                }
                Sender::Http2(s) => {
                    s.ready().await?;
                    *request.version_mut() = Version::HTTP_2;
                    Ok(s.send_request(request).await?.map(Body::Tcp))
                }
                Sender::Http3(s, _) => {
                    let (mut head, body) = request.into_parts();
                    head.version = Version::HTTP_3;
                    let mut stream = s.send_request(Request::from_parts(head, ())).await?;
                    let body = body.collect().await?.to_bytes();
                    if !body.is_empty() {
                        stream.send_data(body).await?;
                    }
                    stream.finish().await?;
                    let answer = stream.recv_response().await?;
                    Ok(answer.map(|()| Body::Quic(Box::new(stream))))
                }
            }
        };
        let mut answer = std::pin::pin!(answer);
        let mut taken = 0;
        let answer: Result<Answer> = loop {
            if let Ok(answer) = tokio::time::timeout(ANSWER_TIMEOUT, answer.as_mut()).await {
                break answer;
            }
            // On a slow line, sending may take longer.
            if progress.taken() == taken {
                bail!("the server does not answer");
            }
            taken = progress.taken();
        };
        let answer = answer?;
        self.closing |=
            header(&answer, "connection").is_some_and(|v| v.eq_ignore_ascii_case("close"));
        Ok(answer)
    }

    pub fn is_closed(&self) -> bool {
        self.closing
            || match &self.sender {
                Sender::Http1(s) => s.is_closed(),
                Sender::Http2(s) => s.is_closed(),
                Sender::Http3(_, conn) => conn.close_reason().is_some(),
            }
    }

    /// Another handle to the same connection, except with HTTP/1.1.
    pub fn share(&self) -> Option<Self> {
        let sender = match &self.sender {
            Sender::Http1(_) => return None,
            Sender::Http2(s) => Sender::Http2(s.clone()),
            Sender::Http3(s, conn) => Sender::Http3(s.clone(), conn.clone()),
        };
        Some(Self {
            sender,
            protocol: self.protocol,
            closing: false,
        })
    }
}

pub fn request(method: &str, url: &Url) -> hyper::http::request::Builder {
    let uri = format!("{}://{}{}", url.scheme, url.authority(), url.path);
    Request::builder()
        .method(method)
        .uri(uri)
        .header(USER_AGENT, concat!("dsync/", env!("CARGO_PKG_VERSION")))
        .header("accept", "*/*")
}

/// The next piece of an answer, `None` at its end.
pub async fn next_chunk(body: &mut Body) -> Result<Option<Bytes>> {
    let body = match body {
        Body::Tcp(body) => body,
        Body::Quic(stream) => {
            let data = tokio::time::timeout(SILENCE, stream.recv_data())
                .await
                .map_err(|_| err!("no data for {} s", SILENCE.as_secs()))??;
            return Ok(data.map(|mut data| data.copy_to_bytes(data.remaining())));
        }
    };
    loop {
        let frame = tokio::time::timeout(SILENCE, body.frame())
            .await
            .map_err(|_| err!("no data for {} s", SILENCE.as_secs()))?;
        match frame.transpose()? {
            None => return Ok(None),
            Some(frame) => {
                if let Ok(data) = frame.into_data() {
                    return Ok(Some(data));
                }
            }
        }
    }
}

/// Reads a whole answer that should be small.
pub async fn read_all(mut body: Body, limit: usize) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(chunk) = next_chunk(&mut body).await? {
        if out.len() + chunk.len() > limit {
            bail!("the answer is too long");
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// What went wrong according to a status, for the user.
pub fn status_error(status: StatusCode) -> Error {
    let e = err!("the server answered {status}");
    match status.as_u16() {
        404 | 410 => e.of(ErrorKind::NotFound),
        401 => e
            .of(ErrorKind::Authentication)
            .hint("it wants a valid login: --user NAME:PASSWORD or --bearer TOKEN"),
        403 => e.of(ErrorKind::PermissionDenied),
        _ => e.of(ErrorKind::Connection),
    }
}

/// Whether the same request may work later.
pub fn is_temporary(status: StatusCode) -> bool {
    status.is_server_error()
        || [StatusCode::TOO_MANY_REQUESTS, StatusCode::REQUEST_TIMEOUT].contains(&status)
}

pub fn header<'a>(response: &'a Answer, name: &str) -> Option<&'a str> {
    response.headers().get(name)?.to_str().ok()
}

/// Reads dates like `Sun, 06 Nov 1994 08:49:37 GMT`, as nanoseconds.
pub fn parse_date(s: &str) -> Option<i64> {
    let mut parts = s.split_once(", ")?.1.split(' ');
    let day: i64 = parts.next()?.parse().ok()?;
    let name = parts.next()?;
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ]
    .iter()
    .position(|m| *m == name)? as i64
        + 1;
    let year: i64 = parts.next()?.parse().ok().filter(|y| *y < 10_000)?;
    let mut time = parts.next()?.split(':').map(|p| p.parse::<i64>().ok());
    let (h, m, s) = (time.next()??, time.next()??, time.next()??);
    Some(from_civil(year, month, day, h * 3600 + m * 60 + s))
}

/// Reads dates like `2024-01-31T12:00:00.000Z` or `2024-01-31T15:00:00+03:00`.
pub fn parse_iso(s: &str) -> Option<i64> {
    let (date, time) = s.trim().split_once('T')?;
    let (clock, zone) = crate::when::split_zone(time)?;
    let digits = |s: &str| s.chars().filter(char::is_ascii_digit).collect::<String>();
    let time = parse_compact(&(digits(date) + &digits(clock)))?;
    Some(time - zone.unwrap_or(0) * 1_000_000_000)
}

/// Reads dates like `20240131120000`, sometimes with a fraction.
pub fn parse_compact(s: &str) -> Option<i64> {
    let s = s.trim();
    let part = |from: usize, to: usize| s.get(from..to)?.parse::<i64>().ok();
    let seconds = part(8, 10)? * 3600 + part(10, 12)? * 60 + part(12, 14)?;
    Some(from_civil(part(0, 4)?, part(4, 6)?, part(6, 8)?, seconds))
}

pub fn base64(data: &[u8]) -> String {
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for part in data.chunks(3) {
        let n = (0..3).fold(0, |n, i| n << 8 | usize::from(*part.get(i).unwrap_or(&0)));
        for i in 0..4 {
            match i <= part.len() {
                true => out.push(DIGITS[n >> (18 - 6 * i) & 63] as char),
                false => out.push('='),
            }
        }
    }
    out
}

pub fn unbase64(text: &str) -> Result<Vec<u8>> {
    let digit = |b: u8| match b {
        b'A'..=b'Z' => Ok(b - b'A'),
        b'a'..=b'z' => Ok(b - b'a' + 26),
        b'0'..=b'9' => Ok(b - b'0' + 52),
        b'+' => Ok(62),
        b'/' => Ok(63),
        _ => Err(err!("invalid base64")),
    };
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    for part in text.trim_end_matches('=').as_bytes().chunks(4) {
        let mut n = 0;
        for i in 0..4 {
            n = n << 6 | u32::from(part.get(i).map_or(Ok(0), |b| digit(*b))?);
        }
        out.extend_from_slice(&n.to_be_bytes()[1..part.len()]);
    }
    Ok(out)
}

/// Nanoseconds since 1970 of a UTC date and the seconds of its day.
pub fn from_civil(year: i64, month: i64, day: i64, seconds: i64) -> i64 {
    // Years that start in March have their leap day at the end.
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    (days * 86_400 + seconds).saturating_mul(1_000_000_000)
}

/// Year, month, day and seconds of the day of a time in seconds since 1970.
pub fn to_civil(seconds: i64) -> (i64, i64, i64, i64) {
    let days = seconds.div_euclid(86_400) + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = era * 400 + year_of_era + i64::from(month <= 2);
    (year, month, day, seconds.rem_euclid(86_400))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        let u = Url::parse("https://a%40b:c@Example.org:8443/x y/%20z?q=1#frag").unwrap();
        assert_eq!(u.user, Some(("a@b".into(), "c".into())));
        assert_eq!(u.authority(), "Example.org:8443");
        assert_eq!(u.path, "/x%20y/%20z?q=1");
        assert_eq!(u.file_name(), " z");
        let u = Url::parse("http://h/a/b?x=/y").unwrap();
        for (to, expected) in [
            ("c", "http://h/a/c"),
            ("/c?d", "http://h/c?d"),
            ("//i/c", "http://i/c"),
            ("https://i:1/", "https://i:1/"),
        ] {
            assert_eq!(u.join(to).unwrap(), Url::parse(expected).unwrap());
        }
        assert_eq!(Url::parse("ftp://[::1]").unwrap().authority(), "[::1]:21");
        assert!(Url::parse("gopher://x/").is_err());
    }

    #[test]
    fn dates() {
        let date = |s| parse_date(s).map(|ns| ns / 1_000_000_000);
        assert_eq!(date("Sun, 06 Nov 1994 08:49:37 GMT"), Some(784_111_777));
        assert_eq!(date("Thu, 01 Jan 1970 00:00:00 GMT"), Some(0));
        assert_eq!(date("Thu, 29 Feb 2024 23:59:59 GMT"), Some(1_709_251_199));
        assert_eq!(date("yesterday"), None);
        let iso = parse_iso("1994-11-06T08:49:37.500Z");
        assert_eq!(iso, Some(784_111_777_000_000_000));
        assert_eq!(parse_iso("1994-11-06T03:49:37-05:00"), iso);
        assert_eq!(parse_iso("yesterday"), None);
        for (data, text) in [("", ""), ("a", "YQ=="), ("ab", "YWI="), ("abc", "YWJj")] {
            assert_eq!(base64(data.as_bytes()), text);
            assert_eq!(unbase64(text).unwrap(), data.as_bytes());
        }
        for day in (-100_000..100_000).step_by(97) {
            let (year, month, day_of_month, seconds) = to_civil(day * 86_400 + 5);
            let ns = from_civil(year, month, day_of_month, seconds);
            assert_eq!(ns, (day * 86_400 + 5) * 1_000_000_000);
        }
    }
}
