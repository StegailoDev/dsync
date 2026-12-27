//! Where files are downloaded from.

use super::fetch::Item;
use super::http::{self, Client, Conn, Protocol, Url, header};
use crate::err;
use crate::error::{Error, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::StatusCode;
use hyper::body::Incoming;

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
}

pub enum Connection {
    Http(Conn),
}

pub enum Body {
    Http(Incoming),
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
        }
    }

    /// Asks for the bytes from `from` up to `to`.
    pub async fn open(
        &self,
        conn: &mut Connection,
        item: &Item,
        from: u64,
        to: u64,
    ) -> Result<Body, Failure> {
        let (Source::Http { headers, host, .. }, Connection::Http(conn)) = (self, conn);
        let mut request = http::request("GET", &item.url);
        request = request.header("range", format!("bytes={from}-{}", to - 1));
        if let Some(validator) = &item.validator {
            request = request.header("if-range", validator);
        }
        if *host == item.url.host {
            for (name, value) in headers {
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
        Ok(Body::Http(response.into_body()))
    }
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
        }
    }

    /// Everything was read, so that the connection can be used again.
    pub async fn finish(self, _conn: Option<&mut Connection>) {
        match self {
            Body::Http(mut body) => {
                // Usually the end is known already.
                let _ = http::next_chunk(&mut body).await;
            }
        }
    }
}
