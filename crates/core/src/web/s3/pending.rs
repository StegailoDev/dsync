//! Uploads in parts, from their start until they are complete or given up.

use super::client::S3;
use super::known::Started;
use crate::error::Result;
use crate::session::Config;
use crate::tasks::{self, Scope};
use std::sync::Arc;
use std::time::Duration;

/// How long giving up on one may take.
const GIVE_UP: Duration = Duration::from_secs(30);

/// What an upload is of.
pub struct What {
    pub key: String,
    /// Tells contents apart.
    pub hash: [u8; 32],
    pub size: u64,
    /// Of each part, except for the last one.
    pub part: u64,
}

/// An upload that is not complete. If it stays like that, the next attempt goes on
/// with it, unless the user does not want that. Then it is given up as soon as
/// nobody needs it any more.
pub struct Pending {
    s3: Arc<S3>,
    key: String,
    id: String,
    /// Locked, so that others can tell that somebody is at work.
    started: Option<Started>,
    keep: bool,
    /// For what has to be done in the end.
    scope: Option<Arc<Scope>>,
}

impl Pending {
    /// Goes on with an earlier upload, or starts one. Also returns the `ETag`s of
    /// the parts that are there.
    pub async fn new(
        s3: &Arc<S3>,
        what: What,
        headers: Vec<(String, String)>,
        cfg: &Config,
    ) -> Result<(Self, Vec<Option<String>>)> {
        let What {
            key,
            hash,
            size,
            part,
        } = what;
        let mut etags = vec![None; size.div_ceil(part) as usize];
        let mut started = Started::load(&s3.identity(), &key);
        let keep = cfg.options.resume;
        let pending = |id: String, started: Started, scope| Self {
            s3: s3.clone(),
            key: key.clone(),
            id,
            started: Some(started),
            keep,
            scope,
        };
        if let Some((id, of)) = started.upload.clone() {
            if keep && of == hash {
                if let Some(parts) = s3.uploaded(&key, &id, size, part).await? {
                    for (index, etag) in parts {
                        etags[index] = Some(etag);
                    }
                    return Ok((pending(id, started, tasks::current()), etags));
                }
            } else if let Err(e) = s3.abort(&key, &id).await {
                let text = format!("{key}: cannot give up on an earlier upload: {e}");
                cfg.events.info(text);
            }
            started.forget();
        }
        // If nobody waits for the answer any more, there is an upload nevertheless.
        let start = {
            let (s3, key, events) = (s3.clone(), key.clone(), cfg.events.clone());
            let scope = tasks::current();
            async move {
                let id = s3.start_upload(&key, headers).await?;
                if let Err(e) = started.save(&id, hash) {
                    events.info(format!("cannot write the cache: {e}"));
                }
                Ok(Self {
                    s3,
                    key,
                    id,
                    started: Some(started),
                    keep,
                    scope,
                })
            }
        };
        let pending: Result<Self> = tasks::surely(start).await?;
        Ok((pending?, etags))
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// The object is there.
    pub fn done(&mut self) {
        if let Some(mut started) = self.started.take() {
            started.forget();
        }
    }

    /// Waits until it is given up.
    pub async fn give_up(mut self) {
        if let Some(task) = self.start_to_give_up() {
            let _ = task.await;
        }
    }

    fn start_to_give_up(&mut self) -> Option<tasks::Task<()>> {
        let mut started = self.started.take()?;
        let (s3, key, id) = (self.s3.clone(), self.key.clone(), self.id.clone());
        let work = async move {
            // Otherwise, it can still be found and removed later.
            if let Ok(Ok(())) = tokio::time::timeout(GIVE_UP, s3.abort(&key, &id)).await {
                started.forget();
            }
        };
        tasks::within(self.scope.clone(), || tasks::try_surely(work))
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        if !self.keep {
            self.start_to_give_up();
        }
    }
}
