//! Requests to S3.

use super::super::hash::Hasher;
use super::super::http::{self, Client, Conn, Protocol, Url, decode, parse_iso};
use super::super::payload::{Contents, Payload};
use super::auth::{Credentials, Settings, Signed, encode, sign};
use super::{Known, Object, Place, REQUESTS_FOR_SMALL, for_all, missing, no_bucket, xml};
use crate::error::{Error, Result};
use crate::filter::Filter;
use crate::limit::Limiter;
use crate::partial::segment;
use crate::session::Config;
use crate::stats::Stats;
use crate::tasks::Set;
use crate::tasks::{self, Task};
use crate::{ErrorKind, err};
use bytes::Bytes;
use hyper::{HeaderMap, Request};
use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc;

const UNSIGNED: &str = "UNSIGNED-PAYLOAD";
/// Longest answer that is not file data.
const ANSWER: usize = 64 << 20;
/// Objects that one request deletes. It could be 1000, but some storages delete
/// one after the other and take a minute for that.
const DELETE_BATCH: usize = 100;
const DELETE_REQUESTS: usize = 16;
/// Objects to delete before telling about it.
pub const DELETE_AT_ONCE: usize = DELETE_BATCH * DELETE_REQUESTS;

/// Parts of a listing to read at the same time.
const LISTS: usize = 32;
/// Expected objects in each of them. A bit less than a page has.
const LISTED_AT_ONCE: usize = 900;

/// How often to delete an upload that comes back.
const ABORTS: usize = 4;

/// An upload that is not complete.
pub struct Upload {
    pub key: String,
    pub id: String,
    pub started: Option<i64>,
}

/// Where a listing goes on.
#[derive(Clone)]
pub enum Start {
    Beginning,
    /// With the first key behind this one.
    After(String),
    /// Where the last page has ended.
    Token(String),
}

/// A bucket.
pub struct S3 {
    client: Client,
    pub place: Place,
    credentials: Option<Credentials>,
    /// `None` for AWS.
    endpoint: Option<Url>,
    region: Mutex<String>,
    /// Seconds that the clock of the server is ahead.
    skew: AtomicI64,
    idle: Mutex<Vec<Conn>>,
    /// Connections that are being made before anyone needs them.
    early: Mutex<VecDeque<Task<Result<Conn>>>>,
    retries: u32,
}

/// A request that did not work.
#[derive(Debug)]
pub struct Failure {
    pub status: Option<u16>,
    pub code: String,
    error: Error,
}

/// An error of the storage.
fn said(code: &str, message: &str) -> Error {
    let e = err!("{code}: {message}");
    match code {
        "AccessDenied" => e.of(ErrorKind::PermissionDenied),
        "InvalidAccessKeyId" | "SignatureDoesNotMatch" | "ExpiredToken" | "InvalidToken" => e
            .of(ErrorKind::Authentication)
            .hint("are these keys for this storage? See also --s3-endpoint and --s3-profile"),
        "NoSuchKey" => e.of(ErrorKind::NotFound),
        "QuotaExceeded" => e.of(ErrorKind::DiskFull),
        _ => e,
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self {
            status: None,
            code: String::new(),
            error,
        }
    }
}

impl From<Failure> for Error {
    fn from(f: Failure) -> Self {
        f.error
    }
}

pub struct Call<'a> {
    pub method: &'a str,
    pub key: &'a str,
    pub query: &'a [(&'a str, &'a str)],
    /// Names in lower case.
    pub headers: Vec<(String, String)>,
    pub body: Contents,
}

/// Contents that go from one storage to another.
pub struct Passed {
    pub len: u64,
    /// The offset, if it is a part.
    pub part: Option<u64>,
    pub expected: Option<[u8; 32]>,
}

impl<'a> Call<'a> {
    pub fn new(method: &'a str, key: &'a str) -> Self {
        Self {
            method,
            key,
            query: &[],
            headers: Vec::new(),
            body: Contents::default(),
        }
    }
}

pub struct Answer {
    pub headers: HeaderMap,
    pub body: String,
}

impl Answer {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name)?.to_str().ok()
    }

    /// Of what the storage has copied itself.
    pub fn etag_of_copy(&self) -> Result<String> {
        xml::text(&self.body, "ETag")
            .map(|e| plain_etag(&e))
            .ok_or_else(|| err!("the answer has no ETag"))
    }

    pub fn etag(&self) -> Result<String> {
        self.header("etag")
            .map(plain_etag)
            .ok_or_else(|| err!("the answer has no ETag"))
    }
}

pub fn plain_etag(s: &str) -> String {
    s.trim_matches('"').to_string()
}

fn plain_key(key: String, encoded: bool) -> String {
    match encoded {
        true => decode(&key.replace('+', " ")),
        false => key,
    }
}

impl S3 {
    pub fn new(place: Place, cfg: &Config) -> Result<Self> {
        let settings = Settings::load(&cfg.s3_keys, cfg.s3_profile.as_deref())?;
        let endpoint = cfg.s3_endpoint.clone().or(settings.endpoint);
        let endpoint = endpoint.map(|e| match e.contains("://") {
            true => Url::parse(&e),
            false => Url::parse(&format!("https://{e}")),
        });
        let region = cfg.s3_region.clone().or(settings.region);
        Ok(Self {
            client: Client::default(),
            place,
            credentials: settings.credentials,
            endpoint: endpoint.transpose()?,
            region: Mutex::new(region.unwrap_or_else(|| "us-east-1".into())),
            skew: AtomicI64::new(0),
            idle: Mutex::default(),
            early: Mutex::default(),
            retries: cfg.retries,
        })
    }

    /// Whether the other bucket is in the same storage.
    pub fn same_storage(&self, other: &Self) -> bool {
        let place = |s3: &Self| {
            s3.endpoint
                .as_ref()
                .map(|e| (e.authority(), e.path.clone()))
        };
        place(self) == place(other)
    }

    /// Tells storages and buckets apart in the local cache.
    pub fn identity(&self) -> String {
        let endpoint = self.endpoint.as_ref();
        let endpoint = endpoint.map_or("aws".into(), |e| format!("{}{}", e.authority(), e.path));
        format!("{endpoint} {}", self.place.bucket)
    }

    /// The URL of an object, or of the bucket.
    pub fn url(&self, key: &str) -> Url {
        let bucket = &self.place.bucket;
        let key = encode(key, true);
        if let Some(endpoint) = &self.endpoint {
            let base = endpoint.path.trim_end_matches('/');
            return Url {
                path: format!("{base}/{bucket}/{key}"),
                ..endpoint.clone()
            };
        }
        let region = self.region.lock().expect("region").clone();
        let suffix = match region.starts_with("cn-") {
            true => "amazonaws.com.cn",
            false => "amazonaws.com",
        };
        // The certificate does not cover names with more dots.
        let (host, path) = match bucket.contains('.') {
            true => (format!("s3.{region}.{suffix}"), format!("/{bucket}/{key}")),
            false => (format!("{bucket}.s3.{region}.{suffix}"), format!("/{key}")),
        };
        Url {
            scheme: "https".into(),
            user: None,
            host,
            port: 443,
            path,
        }
    }

    pub async fn connect(&self) -> Result<Conn> {
        self.client.connect(&self.url(""), Protocol::Http1).await
    }

    async fn request(&self, call: &Call<'_>, body: Payload) -> Result<Request<Payload>> {
        let mut url = self.url(call.key);
        let mut query: Vec<_> = call
            .query
            .iter()
            .map(|(name, value)| format!("{}={}", encode(name, false), encode(value, false)))
            .collect();
        query.sort();
        let query = query.join("&");
        // Over TLS, nobody can change the body anyway.
        let payload = match url.tls() {
            true => UNSIGNED.to_string(),
            false => call.body.sha256().await?,
        };
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?;
        let region = self.region.lock().expect("region").clone();
        let signed = Signed {
            method: call.method,
            path: &url.path,
            query: &query,
            payload: &payload,
            region: &region,
            time: now.as_secs() as i64 + self.skew.load(Relaxed),
        };
        let mut headers = call.headers.clone();
        let credentials = self.credentials.as_ref();
        sign(credentials, &signed, &url.authority(), &mut headers);
        if !query.is_empty() {
            url.path = format!("{}?{query}", url.path);
        }
        let mut request = http::request(call.method, &url);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if body.left() == 0 && matches!(call.method, "PUT" | "POST") {
            request = request.header("content-length", "0");
        }
        Ok(request.body(body)?)
    }

    /// Sends a request through a connection and returns the answer without its
    /// body.
    pub async fn send(&self, conn: &mut Conn, call: &Call<'_>) -> Result<http::Answer> {
        self.send_attempt(conn, call, call.body.payload()).await
    }

    async fn send_attempt(
        &self,
        conn: &mut Conn,
        call: &Call<'_>,
        body: Payload,
    ) -> Result<http::Answer> {
        conn.send(self.request(call, body).await?).await
    }

    /// Learns from an error how to do better. Returns whether to try again.
    pub fn learn(&self, headers: &HeaderMap, code: &str, body: &str) -> bool {
        let get = |name: &str| headers.get(name)?.to_str().ok().map(str::to_string);
        let region = get("x-amz-bucket-region").or_else(|| xml::text(body, "Region"));
        if let Some(region) = region.filter(|r| !r.is_empty()) {
            let mut current = self.region.lock().expect("region");
            if *current != region {
                *current = region;
                self.idle.lock().expect("idle").clear();
                self.early.lock().expect("early").clear();
                return true;
            }
        }
        if code == "RequestTimeTooSkewed" && self.skew.load(Relaxed) == 0 {
            if let Some(server) = get("date").and_then(|d| http::parse_date(&d)) {
                let here = crate::meta::system_time_ns(SystemTime::now());
                self.skew.store((server - here) / 1_000_000_000, Relaxed);
                return true;
            }
        }
        false
    }

    /// Reads what went wrong.
    pub async fn failure(&self, response: http::Answer) -> (Failure, bool) {
        let status = response.status();
        let headers = response.headers().clone();
        let body = http::read_all(response.into_body(), 1 << 20).await;
        let body = String::from_utf8_lossy(&body.unwrap_or_default()).into_owned();
        let code = xml::text(&body, "Code").unwrap_or_default();
        let message = xml::text(&body, "Message").unwrap_or_default();
        let error = match (code.as_str(), status.as_u16()) {
            ("NoSuchBucket", _) => no_bucket(&self.place),
            ("" | "AccessDenied", 403) if self.credentials.is_none() => {
                err!("access denied, and no keys were found")
                    .of(ErrorKind::Authentication)
                    .hint(
                        "give --s3-access-key and --s3-secret-key, set AWS_ACCESS_KEY_ID and \
                         AWS_SECRET_ACCESS_KEY, or name a section of ~/.aws/credentials with \
                         --s3-profile",
                    )
            }
            ("", _) => http::status_error(status),
            _ => said(&code, &message),
        };
        let again = self.learn(&headers, &code, &body);
        let failure = Failure {
            status: Some(status.as_u16()),
            code,
            error,
        };
        (failure, again || http::is_temporary(status))
    }

    /// Starts to connect, for requests that will probably follow.
    pub fn connect_early(self: &Arc<Self>, count: usize) {
        let mut early = self.early.lock().expect("early");
        for _ in 0..count {
            let s3 = self.clone();
            early.push_back(tasks::spawn(async move { s3.connect().await }));
        }
    }

    /// A connection that nothing was sent through yet.
    pub async fn connect_for_data(&self) -> Result<Conn> {
        loop {
            let Some(early) = self.early.lock().expect("early").pop_front() else {
                return self.connect().await;
            };
            match early.await {
                Ok(Ok(conn)) if !conn.is_closed() => return Ok(conn),
                _ => {}
            }
        }
    }

    /// Sends a request and reads the whole answer. Tries again if that may help.
    pub async fn call(&self, call: Call<'_>) -> Result<Answer, Failure> {
        let (headers, body) = self.exchange(&call, None).await?;
        let body = String::from_utf8(body).map_err(Error::from)?;
        Ok(Answer { headers, body })
    }

    /// Loads `len` bytes. Tries again if that may help.
    pub async fn load(&self, call: Call<'_>, len: u64, limit: &Limiter) -> Result<Bytes, Failure> {
        let (_, body) = self.exchange(&call, Some((len, limit))).await?;
        Ok(body.into())
    }

    async fn exchange(
        &self,
        call: &Call<'_>,
        data: Option<(u64, &Limiter)>,
    ) -> Result<(HeaderMap, Vec<u8>), Failure> {
        let mut failures = 0;
        loop {
            let (mut conn, used) = self.connection().await?;
            let body = call.body.payload();
            let attempt = body.attempt();
            let result = self.attempt(&mut conn, call, body, data).await;
            if attempt.progress.has_changed() {
                return Err(err!("file changed while being sent").into());
            }
            let e = match result {
                Ok(Ok(answer)) => {
                    attempt.done();
                    self.idle.lock().expect("idle").push(conn);
                    return Ok(answer);
                }
                Ok(Err((failure, false))) => return Err(failure),
                Ok(Err((failure, true))) => failure,
                // The server has closed it in the meantime.
                Err(_) if used => continue,
                Err(e) => e.into(),
            };
            if failures >= self.retries {
                return Err(e);
            }
            tokio::time::sleep(Duration::from_millis(100 << failures.min(6))).await;
            failures += 1;
        }
    }

    /// A connection, and whether it was used before.
    async fn connection(&self) -> Result<(Conn, bool)> {
        let idle = self.idle.lock().expect("idle").pop();
        match idle.filter(|conn| !conn.is_closed()) {
            Some(conn) => Ok((conn, true)),
            None => Ok((self.connect_for_data().await?, false)),
        }
    }

    /// Whether what is stored has to be known before the first byte is sent.
    pub fn wants_hash_first(&self) -> bool {
        !self.url("").tls()
    }

    /// Stores what another request loads from `source`, without keeping it in
    /// memory. Returns their hash, too. Tries again if that may help.
    pub async fn pass_on(
        &self,
        source: &S3,
        get: &Call<'_>,
        put: &Call<'_>,
        what: Passed,
        stats: &Arc<Stats>,
    ) -> Result<(Answer, [u8; 32]), Failure> {
        let mut failures = 0;
        loop {
            let opened = async {
                let (mut conn, used) = source.connection().await?;
                let answer = source.send(&mut conn, get).await;
                Ok::<_, Error>((conn, used, answer))
            };
            let (from, to) = http::both(opened, self.connection()).await;
            let ((mut to, to_used), (from, from_used, answer)) = (to?, from?);
            let e: Failure = match answer {
                Err(_) if from_used => {
                    self.idle.lock().expect("idle").push(to);
                    continue;
                }
                Err(e) => e.into(),
                Ok(answer) if !answer.status().is_success() => {
                    let (failure, again) = source.failure(answer).await;
                    if !again {
                        return Err(failure);
                    }
                    failure
                }
                Ok(answer) => {
                    let http::Body::Tcp(body) = answer.into_body() else {
                        return Err(err!("unexpected protocol").into());
                    };
                    let hasher = Hasher::new(what.part);
                    let body = Payload::passing(body, what.len, hasher, what.expected, stats);
                    let attempt = body.attempt();
                    match self.attempt(&mut to, put, body, None).await {
                        Ok(Ok((headers, body))) => {
                            let hash = attempt.progress.hash();
                            let hash = hash.ok_or_else(|| err!("nothing was sent"))?;
                            attempt.done();
                            source.idle.lock().expect("idle").push(from);
                            self.idle.lock().expect("idle").push(to);
                            let body = String::from_utf8(body).map_err(Error::from)?;
                            return Ok((Answer { headers, body }, hash));
                        }
                        _ if attempt.progress.has_changed() => {
                            let e = err!("the contents do not match the checksum of the object");
                            return Err(e.of(ErrorKind::Corrupt).into());
                        }
                        Ok(Err((failure, false))) => return Err(failure),
                        Ok(Err((failure, true))) => failure,
                        // The server had closed it. The next one may be new.
                        Err(_) if to_used => continue,
                        Err(e) => e.into(),
                    }
                }
            };
            if failures >= self.retries {
                return Err(e);
            }
            tokio::time::sleep(Duration::from_millis(100 << failures.min(6))).await;
            failures += 1;
        }
    }

    async fn attempt(
        &self,
        conn: &mut Conn,
        call: &Call<'_>,
        body: Payload,
        data: Option<(u64, &Limiter)>,
    ) -> Result<Result<(HeaderMap, Vec<u8>), (Failure, bool)>> {
        let response = self.send_attempt(conn, call, body).await?;
        if !response.status().is_success() {
            return Ok(Err(self.failure(response).await));
        }
        let headers = response.headers().clone();
        if let Some((len, limit)) = data {
            let mut body = response.into_body();
            let mut data = Vec::with_capacity(len as usize);
            while let Some(piece) = http::next_chunk(&mut body).await? {
                limit.wait(piece.len()).await;
                data.extend_from_slice(&piece);
                if data.len() as u64 > len {
                    break;
                }
            }
            if data.len() as u64 != len {
                return Err(err!("the answer has the wrong size"));
            }
            return Ok(Ok((headers, data)));
        }
        let body = http::read_all(response.into_body(), ANSWER).await?;
        // Long operations answer before they know how they end.
        let text = std::str::from_utf8(&body)?;
        let root = text.split_once("?>").map_or(text, |(_, rest)| rest);
        if root.trim_start().starts_with("<Error>") {
            let code = xml::text(root, "Code").unwrap_or_default();
            let message = xml::text(root, "Message").unwrap_or_default();
            let error = said(&code, &message);
            let again = matches!(code.as_str(), "InternalError" | "SlowDown");
            let status = None;
            return Ok(Err((
                Failure {
                    status,
                    code,
                    error,
                },
                again,
            )));
        }
        Ok(Ok((headers, body)))
    }

    /// An object to measure with: the one that is meant, or a large one below it.
    pub async fn example(&self) -> Result<(String, u64)> {
        let key = self.place.key.clone();
        if !key.is_empty() && !key.ends_with('/') {
            if let Some((object, _)) = self.head(&key).await? {
                return Ok((object.key, object.size));
            }
        }
        let (objects, _) = self.list(&key, &Start::Beginning).await?;
        let largest = objects.into_iter().max_by_key(|o| o.size);
        largest
            .filter(|o| o.size > 0)
            .map(|o| (o.key, o.size))
            .ok_or_else(|| err!("there is no object to measure with").of(ErrorKind::NotFound))
    }

    /// `None` if there is no such object.
    pub async fn head(&self, key: &str) -> Result<Option<(Object, Known)>> {
        let found = self.head_with_headers(key).await?;
        Ok(found.map(|(object, headers)| (object, Known::from_headers(&headers))))
    }

    /// The keys of those objects whose files have the right time.
    pub async fn with_time(
        self: &Arc<Self>,
        mut objects: Vec<Object>,
        filter: &Filter,
    ) -> Result<HashSet<String>> {
        // A file cannot have changed after it was stored.
        objects.retain(|o| !filter.is_too_old(o.modified));
        let ask = |object: Object| {
            let s3 = self.clone();
            async move {
                let found = s3.head(&object.key).await?;
                Ok(found.map(|(now, known)| (now.key, known.meta_or(now.modified))))
            }
        };
        let found: Vec<Result<_>> = for_all(objects, REQUESTS_FOR_SMALL, ask).await?;
        let found: Vec<_> = found.into_iter().collect::<Result<_>>()?;
        let wanted = found.into_iter().flatten().filter(|(_, m)| filter.wants(m));
        Ok(wanted.map(|(key, _)| key).collect())
    }

    pub async fn head_with_headers(&self, key: &str) -> Result<Option<(Object, HeaderMap)>> {
        let answer = match self.call(Call::new("HEAD", key)).await {
            Ok(answer) => answer,
            Err(e) if missing(&e) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let size = answer.header("content-length").and_then(|s| s.parse().ok());
        let modified = answer.header("last-modified").and_then(http::parse_date);
        let object = Object {
            key: key.to_string(),
            size: size.ok_or_else(|| err!("the answer has no length"))?,
            etag: answer.etag()?,
            modified: modified.unwrap_or(0),
        };
        Ok(Some((object, answer.headers)))
    }

    /// One page of a listing, and where the next one starts.
    pub async fn list(&self, prefix: &str, start: &Start) -> Result<(Vec<Object>, Option<String>)> {
        let xml = self.listing(prefix, start, false).await?;
        let encoded = xml::text(&xml, "EncodingType").is_some();
        let objects = xml::all(&xml, "Contents").filter_map(|c| {
            let key = xml::text(c, "Key")?;
            Some(Object {
                key: plain_key(key, encoded),
                size: xml::text(c, "Size")?.parse().ok()?,
                etag: plain_etag(&xml::text(c, "ETag").unwrap_or_default()),
                modified: xml::text(c, "LastModified")
                    .and_then(|t| parse_iso(&t))
                    .unwrap_or(0),
            })
        });
        let more = xml::text(&xml, "IsTruncated").as_deref() == Some("true");
        let next = xml::text(&xml, "NextContinuationToken").filter(|_| more);
        Ok((objects.collect(), next))
    }

    async fn listing(&self, prefix: &str, start: &Start, directories: bool) -> Result<String> {
        let mut query = vec![
            ("list-type", "2"),
            ("encoding-type", "url"),
            ("prefix", prefix),
        ];
        match start {
            Start::Beginning => {}
            Start::After(key) => query.push(("start-after", key)),
            Start::Token(token) => query.push(("continuation-token", token)),
        }
        if directories {
            query.push(("delimiter", "/"));
        }
        let mut call = Call::new("GET", "");
        call.query = &query;
        Ok(self.call(call).await?.body)
    }

    /// Lists everything with a prefix. The pages come in any order, and an error
    /// is the last thing that comes.
    ///
    /// Long listings are read in several places at once. `keys` are some that are
    /// probably there and tell where to start. That depends on the order of the
    /// objects, which only AWS promises. Where nothing may be missing, the listing
    /// has to be `strict`. Otherwise, objects may come twice.
    pub fn list_all(
        self: &Arc<Self>,
        prefix: &str,
        keys: Vec<String>,
        strict: bool,
    ) -> mpsc::Receiver<Result<Vec<Object>>> {
        let (pages, out) = mpsc::channel(LISTS);
        let (s3, prefix) = (self.clone(), prefix.to_string());
        let at_once = match &self.endpoint {
            Some(_) => !strict,
            // Those with one availability zone have no order.
            None => !self.place.bucket.ends_with("--x-s3"),
        };
        tasks::spawn(async move {
            let listed = s3.list_into(&pages, &prefix, keys, at_once).await;
            if let Err(e) = listed {
                let _ = pages.send(Err(e)).await;
            }
        });
        out
    }

    async fn list_into(
        self: &Arc<Self>,
        pages: &mpsc::Sender<Result<Vec<Object>>>,
        prefix: &str,
        keys: Vec<String>,
        at_once: bool,
    ) -> Result<()> {
        let (first, next) = self.list(prefix, &Start::Beginning).await?;
        let in_order = first.is_sorted_by(|a, b| a.key < b.key);
        let last = first.last().map(|o| o.key.clone());
        let _ = pages.send(Ok(first)).await;
        let Some(next) = next else { return Ok(()) };
        let places = match last.filter(|_| at_once && in_order) {
            Some(last) => self.places(prefix, keys, &last).await,
            None => Vec::new(),
        };
        let mut lists = Set::new();
        let mut start = Start::Token(next);
        for end in places.into_iter().map(Some).chain([None]) {
            let (s3, pages, prefix) = (self.clone(), pages.clone(), prefix.to_string());
            let next = end.clone().map(Start::After);
            lists.spawn(async move { s3.list_range(&pages, &prefix, start, end).await });
            match next {
                Some(next) => start = next,
                None => break,
            }
        }
        let mut in_order = true;
        while let Some(result) = lists.join_next().await {
            in_order &= result??;
        }
        if !in_order {
            let all = self.list_range(pages, prefix, Start::Beginning, None);
            all.await?;
        }
        Ok(())
    }

    /// Keys behind `last` that divide the rest of a listing.
    async fn places(&self, prefix: &str, mut keys: Vec<String>, last: &str) -> Vec<String> {
        keys.retain(|key| key.as_str() > last && key.starts_with(prefix));
        let mut lists = keys.len().div_ceil(LISTED_AT_ONCE);
        if keys.is_empty() {
            // The directories have to do.
            let start = Start::After(last.to_string());
            let Ok(xml) = self.listing(prefix, &start, true).await else {
                return Vec::new();
            };
            let encoded = xml::text(&xml, "EncodingType").is_some();
            let names = xml::all(&xml, "CommonPrefixes").filter_map(|p| xml::text(p, "Prefix"));
            keys = names.map(|name| plain_key(name, encoded)).collect();
            keys.retain(|key| key.as_str() > last);
            lists = keys.len() + 1;
        }
        keys.sort();
        let lists = lists.min(LISTS);
        let mut places: Vec<_> = (1..lists)
            .map(|i| keys[(i * keys.len() / lists).min(keys.len() - 1)].clone())
            .collect();
        places.dedup();
        places
    }

    /// Lists up to and including the key `end`. Returns whether the objects came
    /// in the expected order.
    async fn list_range(
        &self,
        pages: &mpsc::Sender<Result<Vec<Object>>>,
        prefix: &str,
        mut start: Start,
        end: Option<String>,
    ) -> Result<bool> {
        let mut in_order = true;
        let mut before = String::new();
        // Even if the storage does not know how to start there.
        let after = match &start {
            Start::After(key) => key.clone(),
            _ => String::new(),
        };
        loop {
            let (mut objects, next) = self.list(prefix, &start).await?;
            for object in &objects {
                in_order &= before < object.key;
                before.clone_from(&object.key);
            }
            let passed = |end: &String| objects.last().is_some_and(|o| o.key >= *end);
            let is_done = end.as_ref().is_some_and(passed);
            objects.retain(|o| o.key > after && end.as_ref().is_none_or(|end| o.key <= *end));
            if pages.send(Ok(objects)).await.is_err() {
                return Ok(true);
            }
            match next.filter(|_| !is_done) {
                Some(next) => start = Start::Token(next),
                None => return Ok(in_order),
            }
        }
    }

    /// Whether there is anything with a prefix.
    pub async fn has_any(&self, prefix: &str) -> Result<bool> {
        Ok(!self.list(prefix, &Start::Beginning).await?.0.is_empty())
    }

    /// Starts an upload in parts and returns its ID.
    pub async fn start_upload(&self, key: &str, headers: Vec<(String, String)>) -> Result<String> {
        let mut call = Call::new("POST", key);
        call.query = &[("uploads", "")];
        call.headers = headers;
        let answer = self.call(call).await?;
        xml::text(&answer.body, "UploadId").ok_or_else(|| err!("the answer has no upload ID"))
    }

    /// The parts that there are of an upload, `None` if the storage knows nothing
    /// of it.
    pub async fn uploaded(
        &self,
        key: &str,
        upload: &str,
        size: u64,
        part: u64,
    ) -> Result<Option<Vec<(usize, String)>>> {
        let mut out = Vec::new();
        let mut marker = "0".to_string();
        loop {
            let mut call = Call::new("GET", key);
            let query = [("uploadId", upload), ("part-number-marker", &marker[..])];
            call.query = &query;
            let xml = match self.call(call).await {
                Ok(answer) => answer.body,
                Err(e) if missing(&e) => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            for p in xml::all(&xml, "Part") {
                let number = |name: &str| xml::text(p, name)?.parse::<u64>().ok();
                let index = number("PartNumber").unwrap_or(0).wrapping_sub(1);
                if index >= size.div_ceil(part) {
                    return Ok(None);
                }
                if number("Size") == Some(segment(size, part, index).1) {
                    let etag = xml::text(p, "ETag").unwrap_or_default();
                    out.push((index as usize, plain_etag(&etag)));
                }
            }
            let more = xml::text(&xml, "IsTruncated").as_deref() == Some("true");
            match xml::text(&xml, "NextPartNumberMarker").filter(|next| more && *next != marker) {
                Some(next) => marker = next,
                None => return Ok(Some(out)),
            }
        }
    }

    /// Gives up on an upload. The storage would keep, and charge for, its parts. It
    /// is no error if there is no such upload.
    pub async fn abort(&self, key: &str, upload: &str) -> Result<()> {
        let query = [("uploadId", upload)];
        for _ in 0..ABORTS {
            let mut call = Call::new("DELETE", key);
            call.query = &query;
            match self.call(call).await {
                Ok(_) => {}
                Err(e) if missing(&e) => return Ok(()),
                Err(e) => return Err(e.into()),
            }
            // A part that was still on its way may have come later.
            if self.parts_of(key, upload).await?.is_none() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Err(err!("the storage does not delete the upload"))
    }

    /// Size of all parts of an upload, and when the last one came. `None` if there
    /// is no such upload.
    pub async fn parts_of(&self, key: &str, upload: &str) -> Result<Option<(u64, i64)>> {
        let (mut size, mut last) = (0, 0);
        let mut marker = "0".to_string();
        loop {
            let mut call = Call::new("GET", key);
            let query = [("uploadId", upload), ("part-number-marker", &marker[..])];
            call.query = &query;
            let xml = match self.call(call).await {
                Ok(answer) => answer.body,
                Err(e) if missing(&e) => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            for part in xml::all(&xml, "Part") {
                size += xml::text(part, "Size").map_or(0, |s| s.parse().unwrap_or(0));
                let time = xml::text(part, "LastModified").and_then(|t| parse_iso(&t));
                last = last.max(time.unwrap_or(0));
            }
            let more = xml::text(&xml, "IsTruncated").as_deref() == Some("true");
            match xml::text(&xml, "NextPartNumberMarker").filter(|next| more && *next != marker) {
                Some(next) => marker = next,
                None => return Ok(Some((size, last))),
            }
        }
    }

    /// All uploads with a prefix that are not complete, and the time at the storage.
    /// Only `None` if it cannot tell.
    pub async fn uploads(&self, prefix: &str) -> Result<(Option<Vec<Upload>>, i64)> {
        let mut out = Vec::new();
        let (mut key_marker, mut id_marker) = (String::new(), String::new());
        loop {
            let mut query = vec![("uploads", ""), ("encoding-type", "url")];
            if !prefix.is_empty() {
                query.push(("prefix", prefix));
            }
            if !key_marker.is_empty() {
                query.push(("key-marker", &key_marker));
                query.push(("upload-id-marker", &id_marker));
            }
            let mut call = Call::new("GET", "");
            call.query = &query;
            let here = || crate::meta::system_time_ns(SystemTime::now());
            let answer = match self.call(call).await {
                Ok(answer) => answer,
                Err(e) if e.status.is_some_and(|s| [405, 501].contains(&s)) => {
                    return Ok((None, here()));
                }
                Err(e) if missing(&e) => return Err(no_bucket(&self.place)),
                Err(e) => return Err(e.into()),
            };
            let now = answer.header("date").and_then(http::parse_date);
            let xml = answer.body;
            let encoded = xml::text(&xml, "EncodingType").is_some();
            out.extend(xml::all(&xml, "Upload").filter_map(|u| {
                Some(Upload {
                    key: plain_key(xml::text(u, "Key")?, encoded),
                    id: xml::text(u, "UploadId")?,
                    started: xml::text(u, "Initiated").and_then(|t| parse_iso(&t)),
                })
            }));
            let more = xml::text(&xml, "IsTruncated").as_deref() == Some("true");
            let next = xml::text(&xml, "NextKeyMarker").map(|key| plain_key(key, encoded));
            let next = (
                next.unwrap_or_default(),
                xml::text(&xml, "NextUploadIdMarker").unwrap_or_default(),
            );
            let is_new = next != (key_marker, id_marker);
            if !more || next.0.is_empty() || !is_new {
                return Ok((Some(out), now.unwrap_or_else(here)));
            }
            (key_marker, id_marker) = next;
        }
    }

    /// Makes an object of the parts. Returns its `ETag`, if the storage tells.
    pub async fn complete_upload(
        &self,
        key: &str,
        upload: &str,
        etags: &[String],
    ) -> Result<Option<String>> {
        let parts: String = (1..)
            .zip(etags)
            .map(|(number, etag)| {
                let etag = xml::escape(etag);
                format!(
                    "<Part><PartNumber>{number}</PartNumber><ETag>&quot;{etag}&quot;</ETag></Part>"
                )
            })
            .collect();
        let ns = "http://s3.amazonaws.com/doc/2006-03-01/";
        let query = [("uploadId", upload)];
        let mut call = Call::new("POST", key);
        call.query = &query;
        call.body =
            format!("<CompleteMultipartUpload xmlns=\"{ns}\">{parts}</CompleteMultipartUpload>")
                .into();
        let answer = self.call(call).await?;
        Ok(xml::text(&answer.body, "ETag").map(|e| plain_etag(&e)))
    }

    /// Deletes objects. Returns those that remain.
    pub async fn delete(self: &Arc<Self>, keys: &[String]) -> Result<Vec<(String, Error)>> {
        let mut batches = keys.chunks(DELETE_BATCH);
        let mut running = Set::new();
        let mut failed = Vec::new();
        loop {
            while running.len() < DELETE_REQUESTS {
                let Some(batch) = batches.next() else { break };
                let (s3, batch) = (self.clone(), batch.to_vec());
                running.spawn(async move { s3.delete_batch(&batch).await });
            }
            match running.join_next().await {
                Some(result) => failed.extend(result??),
                None => return Ok(failed),
            }
        }
    }

    async fn delete_batch(&self, keys: &[String]) -> Result<Vec<(String, Error)>> {
        let list: String = keys
            .iter()
            .map(|k| format!("<Object><Key>{}</Key></Object>", xml::escape(k)))
            .collect();
        let ns = "http://s3.amazonaws.com/doc/2006-03-01/";
        let body = format!("<Delete xmlns=\"{ns}\"><Quiet>true</Quiet>{list}</Delete>");
        let mut call = Call::new("POST", "");
        call.query = &[("delete", "")];
        call.headers = vec![(
            "content-md5".into(),
            super::super::digest::md5_base64(body.as_bytes()),
        )];
        call.body = body.into();
        match self.call(call).await {
            Ok(answer) => Ok(failed_deletes(&answer.body)),
            Err(e) if e.status.is_some_and(|s| [400, 405, 501].contains(&s)) => {
                // Not every storage can delete several at once.
                let mut failed = Vec::new();
                for key in keys {
                    if let Err(e) = self.call(Call::new("DELETE", key)).await {
                        failed.push((key.clone(), e.error));
                    }
                }
                Ok(failed)
            }
            Err(e) => Err(e.into()),
        }
    }
}

fn failed_deletes(body: &str) -> Vec<(String, Error)> {
    let text = |e: &str, name: &str| xml::text(e, name).unwrap_or_default();
    xml::all(body, "Error")
        .map(|e| (text(e, "Key"), said(&text(e, "Code"), &text(e, "Message"))))
        .collect()
}
