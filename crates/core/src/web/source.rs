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
use hyper::body::Incoming;
use std::sync::Arc;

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
        protocol: Protocol,
        /// Sent with every request to the host they are meant for.
        headers: Vec<(String, String)>,
        host: String,
        /// The connection all requests share with HTTP/2.
        shared: tokio::sync::Mutex<Option<Conn>>,
    },
    Ftp {
        client: Client,
    },
    S3(Arc<S3>),
}

pub enum Connection {
    Http(Conn),
    Ftp(Box<Ftp>),
}

pub enum Body {
    Http(Incoming),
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
            protocol,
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
                if *protocol == Protocol::Http1 {
                    let conn = client.connect(&item.url, *protocol).await;
                    return conn.map(Connection::Http).map_err(Failure::Connection);
                }
                let mut shared = shared.lock().await;
                let usable = shared.as_ref().filter(|c| !c.is_closed());
                if let Some(conn) = usable.and_then(Conn::share) {
                    return Ok(Connection::Http(conn));
                }
                let conn = client
                    .connect(&item.url, *protocol)
                    .await
                    .map_err(Failure::Connection)?;
                *shared = conn.share();
                Ok(Connection::Http(conn))
            }
            Source::S3(s3) => {
                let conn = s3.connect_for_data().await;
                conn.map(Connection::Http).map_err(Failure::Connection)
            }
            Source::Ftp { client } => {
                let ftp = Ftp::connect(client, &item.url).await;
                ftp.map(|f| Connection::Ftp(Box::new(f)))
                    .map_err(Failure::Connection)
            }
        }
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

    /// Everything was read. Returns whether the connection can be used again.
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
