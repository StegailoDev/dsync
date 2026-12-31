//! Watching places in S3, which do not tell what changes: they are listed again
//! and again.

use super::index::{Index, Watch};
use crate::error::Result;
use crate::event::{Event, Events, Synced};
use crate::session::{Config, Location, Report};
use crate::tasks;
use crate::web::s3_sync;
use crate::{bail, misuse};
use std::path::Path;
use std::time::Duration;

/// How often a place in S3 is listed.
const LIST_EVERY: Duration = Duration::from_secs(30);

pub async fn watch(src: &Location, dst: &Location, cfg: &Config) -> Result<Report> {
    if cfg.two_way && !matches!((src, dst), (Location::S3(_), Location::S3(_))) {
        misuse!("between S3 and a directory, only one direction can be watched (see --one-way)");
    }
    // Changes in a local source are noticed at once.
    let mut changes = None;
    let mut watching = tasks::Set::new();
    if let Location::Local(path) = src {
        if !Path::new(path).is_dir() {
            bail!("{path} is not a directory");
        }
        let (index, rx) = Index::new(Path::new(path), &cfg.options, Events::default())?;
        let events = cfg.events.clone();
        watching.spawn(async move {
            let started = {
                let index = index.clone();
                tasks::spawn_blocking(move || {
                    let watch = Watch::start(&index.root, &events);
                    index.scan();
                    watch
                })
            };
            if let Ok(watch) = started.await {
                watch.run(index).await;
            }
        });
        changes = Some(rx);
    }
    let mut worked = false;
    loop {
        if let Some(rx) = &mut changes {
            while rx.try_recv().is_ok() {}
        }
        let mut again = changes.is_none();
        match s3_sync(src, dst, cfg).await {
            Ok(report) => {
                let t = &report.receiver;
                again |= report.errors() > 0;
                if !worked {
                    worked = true;
                    cfg.events.emit(Event::Watching {
                        files: t.files,
                        bytes: t.bytes,
                    });
                }
                if t.files_transferred + t.files_deleted > 0 {
                    cfg.events.emit(Event::Synced(Synced {
                        to_dst: t.files_transferred - report.files_to_src,
                        to_src: report.files_to_src,
                        deleted: t.files_deleted,
                        literal_bytes: t.literal_bytes,
                        elapsed: report.elapsed,
                        ..Synced::default()
                    }));
                }
            }
            Err(e) if !worked => return Err(e),
            Err(e) => {
                cfg.events.warn(e.to_string());
                again = true;
            }
        }
        match &mut changes {
            Some(rx) if again => {
                let _ = tokio::time::timeout(LIST_EVERY, rx.recv()).await;
            }
            Some(rx) => {
                rx.recv().await;
            }
            None => tokio::time::sleep(LIST_EVERY).await,
        }
    }
}
