//! Names, passwords and keys that were given as options.

use super::http::Url;
use crate::error::Result;
use crate::session::Config;
use crate::{bail, misuse};
use std::fmt;

/// Something that must not get into logs.
#[derive(Clone, Default, PartialEq)]
pub struct Secret(pub String);

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("(hidden)")
    }
}

/// Keys for S3. They are complete with the first two.
#[derive(Clone, Debug, Default)]
pub struct Keys {
    pub access: Option<Secret>,
    pub secret: Option<Secret>,
    pub session: Option<Secret>,
}

impl Keys {
    pub fn is_empty(&self) -> bool {
        self.access.is_none() && self.secret.is_none() && self.session.is_none()
    }
}

/// How to log in to a web or FTP server.
#[derive(Clone, Debug)]
pub enum Login {
    /// `NAME:PASSWORD`
    Basic(Secret, Secret),
    Bearer(Secret),
}

impl Login {
    pub fn basic(s: &str) -> Result<Self> {
        // What was given may be the password, so it is not shown.
        let Some((name, password)) = s.split_once(':') else {
            bail!("expected NAME:PASSWORD");
        };
        Ok(Self::Basic(Secret(name.into()), Secret(password.into())))
    }

    pub fn bearer(s: &str) -> Result<Self> {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_graphic()) {
            bail!("expected a token without spaces");
        }
        Ok(Self::Bearer(Secret(s.into())))
    }

    /// Puts it into a URL, where it counts more than what is there.
    pub fn apply(login: Option<&Self>, url: &mut Url) -> Result<()> {
        match login {
            Some(Self::Bearer(_)) if url.scheme == "ftp" => {
                misuse!("--bearer is for web servers; FTP servers need --user")
            }
            Some(Self::Bearer(_)) => url.user = None,
            Some(Self::Basic(name, password)) => {
                url.user = Some((name.0.clone(), password.0.clone()));
            }
            None => {}
        }
        Ok(())
    }
}

/// What the user wants to have sent to a web server.
pub fn headers(cfg: &Config, url: &Url) -> Vec<(String, String)> {
    let mut headers = cfg.headers.clone();
    if !headers.iter().any(|(name, _)| name == "authorization") {
        headers.extend(match &cfg.login {
            Some(Login::Bearer(token)) => {
                Some(("authorization".into(), format!("Bearer {}", token.0)))
            }
            _ => url.authorization(),
        });
    }
    headers
}
