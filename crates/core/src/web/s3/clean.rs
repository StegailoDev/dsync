//! Finds uploads in parts that nobody will complete, and gives up on them. The
//! storage keeps their parts, and may charge for them, but does not show them in
//! listings.

use super::client::{S3, Upload};
use super::files::prefix;
use super::known::{self, Dead};
use super::{Place, REQUESTS_FOR_SMALL, for_all};
use crate::clean::{Found, Leftover, failed};
use crate::error::Result;
use crate::filter::Filter;
use crate::session::Config;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// How long an upload that somebody else has started may take for a part.
const PROBABLY_USED: Duration = Duration::from_secs(3600);

struct Item {
    upload: Upload,
    /// This computer has started it and does not work on it any more.
    dead: Option<Dead>,
    listed: bool,
}

pub async fn clean(place: &Place, older_than: Duration, cfg: &Config) -> Result<Vec<Found>> {
    let s3 = Arc::new(S3::new(place.clone(), cfg)?);
    let prefix = prefix(place);
    let filter = Filter::new(&cfg.options)?;
    let (listed, now) = s3.uploads(&prefix).await?;
    if listed.is_none() {
        cfg.events
            .warn("this storage cannot list unfinished uploads: only those from this computer are looked at");
    }
    // Not every storage lists all of them.
    let scope = format!("{}/{prefix}", s3.identity());
    let mut dead = HashMap::new();
    for one in known::interrupted() {
        let place = one.record.place.as_ref();
        // Nobody knows where those without a place belong, nor if someone uses them.
        if place.is_some_and(|place| place.starts_with(&scope)) {
            dead.insert(one.record.id.clone(), one);
        }
    }
    let mut items: Vec<_> = listed
        .into_iter()
        .flatten()
        .map(|upload| Item {
            dead: dead.remove(&upload.id),
            upload,
            listed: true,
        })
        .collect();
    let bucket = s3.identity().len() + 1;
    items.extend(dead.into_values().map(|one| Item {
        upload: Upload {
            key: one.record.place.as_deref().unwrap_or_default()[bucket..].into(),
            id: one.record.id.clone(),
            started: None,
        },
        dead: Some(one),
        listed: false,
    }));
    items.retain(|item| {
        let rel = item.upload.key.strip_prefix(&prefix);
        rel.is_some_and(|rel| !rel.is_empty() && !filter.excludes_below(rel))
    });
    let requests = cfg.requests(REQUESTS_FOR_SMALL);
    let dry_run = cfg.options.dry_run;
    let prefix = prefix.len();
    let found = for_all(items, requests, |item| {
        let s3 = s3.clone();
        async move {
            let rel = item.upload.key[prefix..].to_string();
            let one = clean_one(&s3, item, now, older_than, dry_run, &rel).await;
            one.unwrap_or_else(|e| Some(failed(&rel, &e)))
        }
    });
    Ok(found.await?.into_iter().flatten().collect())
}

/// Returns `None` if there is no such upload any more.
async fn clean_one(
    s3: &S3,
    item: Item,
    now: i64,
    older_than: Duration,
    dry_run: bool,
    rel: &str,
) -> Result<Option<Found>> {
    let Item {
        upload,
        dead,
        listed,
    } = item;
    let forget = |dead: Option<Dead>| {
        if let Some(dead) = dead.filter(|_| !dry_run) {
            dead.forget();
        }
    };
    let (size, last) = match s3.parts_of(&upload.key, &upload.id).await? {
        Some(parts) => parts,
        None if !listed => {
            forget(dead);
            return Ok(None);
        }
        // Some still list what they do not have any more.
        None => (0, 0),
    };
    let last = last.max(upload.started.unwrap_or(0));
    if last == 0 && dead.is_none() {
        // Nobody can tell how old it is.
        return Ok(Some(Found::InUse));
    }
    let age = Duration::from_nanos((now - last).try_into().unwrap_or(0));
    if age < older_than {
        return Ok(Some(Found::Newer));
    }
    if dead.is_none() && age < PROBABLY_USED {
        return Ok(Some(Found::InUse));
    }
    if !dry_run {
        s3.abort(&upload.key, &upload.id).await?;
    }
    forget(dead);
    Ok(Some(Found::Removed(Leftover::new(rel.into(), size, last))))
}
