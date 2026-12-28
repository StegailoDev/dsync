//! Where files are downloaded from.

use super::fetch::Item;
use super::ftp::{self, Ftp};
use super::http::{self, Client, Conn, Protocol, Url, header};
use super::s3::{Call, Known, S3};
use crate::err;
use crate::error::{Error, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::StatusCode;
use std::sync::{Arc, Mutex};

/// Requests that share a connection. More of them are not faster than one if
/// the network limits every connection.
const STREAMS: usize = 4;

/// Why something could not be loaded.
pub enum Failure {
    /// The file cannot be loaded at all.
    File(Error),
    /// Another attempt may work.
    Connection(Error),
}

pub enum Source {
    Http {
        client: Client,
        protocol: Mutex<Protocol>,
        /// Sent with every request to the host they are meant for.
        headers: Vec<(String, String)>,
        host: String,
        /// The connection for the next requests with HTTP/2 or HTTP/3, and how
        /// many use it.
        shared: tokio::sync::Mutex<Option<(Conn, usize)>>,
    },
    Ftp {
        client: Client,
        url: Url,
        /// Connections that are open already. Some servers take seconds to
        /// check a password.
        ready: Mutex<Vec<Ftp>>,
    },
    S3(Arc<S3>),
}

pub enum Connection {
    Http(Conn),
    Ftp(Box<Ftp>),
}

pub enum Body {
    Http(http::Body),
    Ftp(ftp::Data),
}

impl Connection {
    pub fn is_closed(&self) -> bool {
        match self {
            Connection::Http(conn) => conn.is_closed(),
            Connection::Ftp(_) => false,
        }
    }
}

impl Source {
    pub fn http(
        client: Client,
        protocol: Protocol,
        url: &Url,
        headers: Vec<(String, String)>,
    ) -> Self {
        Self::Http {
            client,
            protocol: Mutex::new(protocol),
            headers,
            host: url.host.clone(),
            shared: tokio::sync::Mutex::new(None),
        }
    }

    pub async fn connect(&self, item: &Item) -> Result<Connection, Failure> {
        match self {
            Source::Http {
                client,
                protocol,
                shared,
                ..
            } => {
                let protocol = *protocol.lock().expect("protocol");
                if protocol == Protocol::Http1 {
                    let conn = client.connect(&item.url, protocol).await;
                    return conn.map(Connection::Http).map_err(Failure::Connection);
                }
                let mut shared = shared.lock().await;
                if let Some((conn, users)) = shared.as_mut() {
                    let usable = !conn.is_closed() && conn.protocol == protocol;
                    if let Some(conn) = conn.share().filter(|_| usable && *users < STREAMS) {
                        *users += 1;
                        return Ok(Connection::Http(conn));
                    }
                }
                let conn = client
                    .connect(&item.url, protocol)
                    .await
                    .map_err(Failure::Connection)?;
                *shared = conn.share().map(|conn| (conn, 1));
                Ok(Connection::Http(conn))
            }
            Source::S3(s3) => {
                let conn = s3.connect_for_data().await;
                conn.map(Connection::Http).map_err(Failure::Connection)
            }
            Source::Ftp { client, ready, .. } => {
                let open = ready.lock().expect("connections").pop();
                let ftp = match open {
                    Some(ftp) => Ok(ftp),
                    None => Ftp::connect(client, &item.url).await,
                };
                ftp.map(|f| Connection::Ftp(Box::new(f)))
                    .map_err(Failure::Connection)
            }
        }
    }

    pub fn ftp(client: Client, url: Url) -> Self {
        let ready = Mutex::new(Vec::new());
        Self::Ftp { client, url, ready }
    }

    /// Connects before it is known for what, `None` where that is no use:
    /// logging in to an FTP server takes long, and nobody should wait for the
    /// part of a file that this connection would have.
    pub async fn connect_early(&self) -> Option<Result<Connection>> {
        let Source::Ftp { client, url, ready } = self else {
            return None;
        };
        let open = ready.lock().expect("connections").pop();
        let ftp = match open {
            Some(ftp) => Ok(ftp),
            None => Ftp::connect(client, url).await,
        };
        Some(ftp.map(|f| Connection::Ftp(Box::new(f))))
    }

    /// Gives away a connection that was used to look at the files.
    pub fn reuse(&self, ftp: Ftp) {
        if let Source::Ftp { ready, .. } = self {
            ready.lock().expect("connections").push(ftp);
        }
    }

    /// What new connections speak.
    pub fn protocol(&self) -> Option<Protocol> {
        match self {
            Source::Http { protocol, .. } => Some(*protocol.lock().expect("protocol")),
            _ => None,
        }
    }

    /// Changes the protocol. Requests that are running come to an end soon.
    pub fn change_to(&self, new: Protocol) {
        if let Source::Http { protocol, .. } = self {
            *protocol.lock().expect("protocol") = new;
        }
    }

    /// Whether a connection speaks what is wanted now.
    pub fn wants(&self, conn: &Connection) -> bool {
        match (self.protocol(), conn) {
            (Some(protocol), Connection::Http(conn)) => conn.protocol == protocol,
            _ => true,
        }
    }

    /// Whether a protocol can be used. If so, the connection is kept.
    pub async fn offers(&self, url: &Url, protocol: Protocol) -> Result<()> {
        if let Source::Http { client, shared, .. } = self {
            let conn = client.connect(url, protocol).await?;
            *shared.lock().await = Some((conn, 0));
        }
        Ok(())
    }

    /// How long a request should take, in seconds. Where one costs more, it is
    /// longer.
    pub fn request_time(&self) -> f64 {
        match self {
            Source::Http { .. } | Source::S3(_) => 2.0,
            Source::Ftp { .. } => 8.0,
        }
    }

    /// Asks for the bytes from `from` up to `to`.
    pub async fn open(
        &self,
        conn: &mut Connection,
        item: &Item,
        from: u64,
        to: u64,
    ) -> Result<(Body, Option<Known>), Failure> {
        let conn = match conn {
            Connection::Http(conn) => conn,
            Connection::Ftp(ftp) => {
                let data = ftp::open(ftp, item, from, to).await?;
                return Ok((Body::Ftp(data), None));
            }
        };
        if let Source::S3(s3) = self {
            return open_s3(s3, conn, item, from, to).await;
        }
        let mut request = http::request("GET", &item.url);
        request = request.header("range", format!("bytes={from}-{}", to - 1));
        if let Some(validator) = &item.validator {
            request = request.header("if-range", validator);
        }
        if let Source::Http { headers, host, .. } = self {
            for (name, value) in headers.iter().filter(|_| *host == item.url.host) {
                request = request.header(name, value);
            }
        }
        let request = request
            .body(Full::default())
            .map_err(|e| Failure::File(e.into()))?;
        let response = conn.send(request).await.map_err(Failure::Connection)?;
        let status = response.status();
        match status {
            StatusCode::PARTIAL_CONTENT => {
                let range = header(&response, "content-range").and_then(parse_range);
                if range != Some((from, item.size)) {
                    return Err(Failure::File(err!("the file changed on the server")));
                }
            }
            StatusCode::OK
            | StatusCode::PRECONDITION_FAILED
            | StatusCode::RANGE_NOT_SATISFIABLE => {
                return Err(Failure::File(err!("the file changed on the server")));
            }
            _ if http::is_temporary(status) => {
                return Err(Failure::Connection(http::status_error(status)));
            }
            _ => return Err(Failure::File(http::status_error(status))),
        }
        Ok((Body::Http(response.into_body()), None))
    }
}

async fn open_s3(
    s3: &S3,
    conn: &mut Conn,
    item: &Item,
    from: u64,
    to: u64,
) -> Result<(Body, Option<Known>), Failure> {
    let mut call = Call::new("GET", item.key.as_deref().unwrap_or_default());
    if item.size > 0 {
        let range = format!("bytes={from}-{}", to - 1);
        call.headers.push(("range".into(), range));
    }
    if let Some(etag) = &item.validator {
        call.headers
            .push(("if-match".into(), format!("\"{etag}\"")));
    }
    let response = s3.send(conn, &call).await.map_err(Failure::Connection)?;
    let status = response.status();
    if status.is_success() {
        let known = Known::from_headers(response.headers());
        return Ok((Body::Http(response.into_body()), Some(known)));
    }
    if matches!(status.as_u16(), 404 | 412 | 416) {
        return Err(Failure::File(err!("the object changed or was deleted")));
    }
    let (failure, again) = s3.failure(response).await;
    Err(match again {
        true => Failure::Connection(failure.into()),
        false => Failure::File(failure.into()),
    })
}

/// Reads the start and the size of the whole file from `Content-Range`.
pub fn parse_range(s: &str) -> Option<(u64, u64)> {
    let (range, size) = s.trim().strip_prefix("bytes")?.trim().split_once('/')?;
    let (from, _) = range.split_once('-')?;
    Some((from.parse().ok()?, size.parse().ok()?))
}

impl Body {
    pub async fn next(&mut self) -> Result<Option<Bytes>> {
        match self {
            Body::Http(body) => http::next_chunk(body).await,
            Body::Ftp(data) => data.next().await,
        }
    }

    /// Whether the connection is still good after only a part of the data.
    pub fn can_stop(&self) -> bool {
        matches!(self, Body::Ftp(_))
    }

    /// No more is wanted. Returns whether the connection can be used again.
    pub async fn finish(self, conn: Option<&mut Connection>) -> bool {
        match self {
            // Usually the end is known already.
            Body::Http(mut body) => matches!(http::next_chunk(&mut body).await, Ok(None)),
            Body::Ftp(data) => {
                drop(data);
                match conn {
                    Some(Connection::Ftp(ftp)) => ftp.finish().await,
                    _ => false,
                }
            }
        }
    }
}
