//! Credentials, settings and signatures (AWS Signature Version 4).

use super::super::Keys;
use super::super::http::to_civil;
use crate::error::Result;
use crate::wire::hex;
use crate::{ErrorKind, err, misuse};
use ring::{digest, hmac};
use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;

#[derive(Clone)]
pub struct Credentials {
    id: String,
    secret: String,
    token: Option<String>,
}

impl Credentials {
    fn given(keys: &Keys) -> Result<Option<Self>> {
        match keys {
            _ if keys.is_empty() => Ok(None),
            Keys {
                access: Some(id),
                secret: Some(secret),
                session,
            } => Ok(Some(Self {
                id: id.0.clone(),
                secret: secret.0.clone(),
                token: session.as_ref().map(|t| t.0.clone()),
            })),
            _ => misuse!("--s3-access-key and --s3-secret-key are only useful together"),
        }
    }
}

// The secret must not get into logs.
impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Credentials({})", self.id)
    }
}

/// How to reach the storage, from the same places as the AWS tools.
#[derive(Clone, Debug, Default)]
pub struct Settings {
    /// `None` for public buckets.
    pub credentials: Option<Credentials>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
}

impl Settings {
    /// `keys` and `profile` were given as options.
    pub fn load(keys: &Keys, profile: Option<&str>) -> Result<Self> {
        let given_keys = Credentials::given(keys)?;
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let given = profile.map(str::to_string).or_else(|| var("AWS_PROFILE"));
        let name = given.clone().unwrap_or_else(|| "default".into());
        let read = |file: &str, var_name: &str| {
            let path = var(var_name).map(PathBuf::from).or_else(|| {
                let home = var("HOME").or_else(|| var("USERPROFILE"))?;
                Some(PathBuf::from(home).join(".aws").join(file))
            });
            path.and_then(|p| std::fs::read_to_string(p).ok())
                .unwrap_or_default()
        };
        let config = read("config", "AWS_CONFIG_FILE");
        let secrets = read("credentials", "AWS_SHARED_CREDENTIALS_FILE");
        let mut values = section(&config, &name).unwrap_or_default();
        let config_name = format!("profile {name}");
        values.extend(section(&config, &config_name).unwrap_or_default());
        values.extend(section(&secrets, &name).unwrap_or_default());
        if values.is_empty() {
            if let Some(name) = given {
                let e = err!("there is no profile {name} in the AWS configuration");
                return Err(e.of(ErrorKind::Usage));
            }
        }
        let from_vars = || {
            Some(Credentials {
                id: var("AWS_ACCESS_KEY_ID")?,
                secret: var("AWS_SECRET_ACCESS_KEY")?,
                token: var("AWS_SESSION_TOKEN"),
            })
        };
        let from_files = || {
            Some(Credentials {
                id: values.get("aws_access_key_id")?.clone(),
                secret: values.get("aws_secret_access_key")?.clone(),
                token: values.get("aws_session_token").cloned(),
            })
        };
        let credentials = given_keys.or_else(|| match profile {
            // What was asked for on the command line comes first.
            Some(_) => from_files().or_else(from_vars),
            None => from_vars().or_else(from_files),
        });
        let setting = |vars: [&str; 2], name: &str| {
            let from_vars = || vars.iter().find_map(|name| var(name));
            let from_files = || values.get(name).cloned();
            match profile {
                Some(_) => from_files().or_else(from_vars),
                None => from_vars().or_else(from_files),
            }
        };
        let region = setting(["AWS_REGION", "AWS_DEFAULT_REGION"], "region");
        let endpoint = setting(["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"], "endpoint_url");
        Ok(Self {
            credentials,
            region,
            endpoint,
        })
    }
}

/// The settings below `[name]`.
fn section(ini: &str, name: &str) -> Option<HashMap<String, String>> {
    let mut found = None;
    let mut inside = false;
    for line in ini.lines() {
        let trimmed = line.trim();
        if let Some(header) = trimmed.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            inside = header.split_whitespace().eq(name.split_whitespace());
            if inside {
                found.get_or_insert_with(HashMap::new);
            }
        } else if inside && !line.starts_with([' ', '\t', '#', ';']) {
            if let (Some((key, value)), Some(found)) = (trimmed.split_once('='), &mut found) {
                found.insert(key.trim().to_ascii_lowercase(), value.trim().to_string());
            }
        }
    }
    found
}

/// Percent-encodes everything but unreserved characters.
pub fn encode(s: &str, keep_slashes: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            b'/' if keep_slashes => out.push('/'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

pub fn sha256(data: &[u8]) -> String {
    hex(digest::digest(&digest::SHA256, data).as_ref())
}

/// What is signed of a request.
pub struct Signed<'a> {
    pub method: &'a str,
    /// Encoded.
    pub path: &'a str,
    /// Encoded and sorted.
    pub query: &'a str,
    /// Hash of the body, or `UNSIGNED-PAYLOAD`.
    pub payload: &'a str,
    pub region: &'a str,
    /// Seconds since 1970.
    pub time: i64,
}

/// Adds what proves who sent a request. All `headers` are signed.
pub fn sign(
    credentials: Option<&Credentials>,
    request: &Signed<'_>,
    host: &str,
    headers: &mut Vec<(String, String)>,
) {
    let time = timestamp(request.time);
    let Some(credentials) = credentials else {
        return;
    };
    headers.push(("x-amz-content-sha256".into(), request.payload.into()));
    headers.push(("x-amz-date".into(), time.clone()));
    if let Some(token) = &credentials.token {
        headers.push(("x-amz-security-token".into(), token.clone()));
    }
    let mut signed: Vec<_> = headers.iter().map(|(n, v)| (&n[..], v.trim())).collect();
    signed.push(("host", host));
    signed.sort();
    let names: Vec<_> = signed.iter().map(|(name, _)| *name).collect();
    let names = names.join(";");
    let lines: String = signed.iter().map(|(n, v)| format!("{n}:{v}\n")).collect();
    let canonical = format!(
        "{}\n{}\n{}\n{lines}\n{names}\n{}",
        request.method, request.path, request.query, request.payload
    );
    let day = &time[..8];
    let scope = format!("{day}/{}/s3/aws4_request", request.region);
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{time}\n{scope}\n{}",
        sha256(canonical.as_bytes())
    );
    let mac = |key: &[u8], data: &str| {
        let key = hmac::Key::new(hmac::HMAC_SHA256, key);
        hmac::sign(&key, data.as_bytes())
    };
    let mut key = mac(format!("AWS4{}", credentials.secret).as_bytes(), day);
    for part in [request.region, "s3", "aws4_request"] {
        key = mac(key.as_ref(), part);
    }
    let signature = hex(mac(key.as_ref(), &to_sign).as_ref());
    let id = &credentials.id;
    let value = format!(
        "AWS4-HMAC-SHA256 Credential={id}/{scope}, SignedHeaders={names}, Signature={signature}"
    );
    headers.push(("authorization".into(), value));
}

/// `20130524T000000Z`
fn timestamp(seconds: i64) -> String {
    let (year, month, day, rest) = to_civil(seconds);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        rest / 3600,
        rest / 60 % 60,
        rest % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // From the documentation of Signature Version 4: "GET Bucket Lifecycle".
    #[test]
    fn signs_like_the_example() {
        let credentials = Credentials {
            id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            token: None,
        };
        let request = Signed {
            method: "GET",
            path: "/",
            query: "lifecycle=",
            payload: &sha256(b""),
            region: "us-east-1",
            time: 1_369_353_600,
        };
        let mut headers = Vec::new();
        let host = "examplebucket.s3.amazonaws.com";
        sign(Some(&credentials), &request, host, &mut headers);
        let (_, value) = headers.last().unwrap();
        let expected = "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543";
        assert!(value.ends_with(expected), "{value}");
    }

    #[test]
    fn takes_given_keys() {
        use super::super::super::Secret;
        let key = |s: &str| Some(Secret(s.into()));
        let mut keys = Keys::default();
        assert!(Credentials::given(&keys).unwrap().is_none());
        keys.access = key("id");
        assert!(Credentials::given(&keys).is_err());
        keys.secret = key("confidential");
        let given = Credentials::given(&keys).unwrap().unwrap();
        assert_eq!((&given.id[..], &given.secret[..]), ("id", "confidential"));
        assert!(!format!("{keys:?} {given:?}").contains("confidential"));
    }

    #[test]
    fn reads_profiles() {
        let ini = "[default]\nregion = a\n# x = y\ns3 =\n  x = 1\n[profile two]\nRegion=b\n";
        assert_eq!(section(ini, "default").unwrap()["region"], "a");
        assert_eq!(section(ini, "default").unwrap().get("x"), None);
        assert_eq!(section(ini, "profile two").unwrap()["region"], "b");
        assert_eq!(section(ini, "three"), None);
        assert_eq!(encode("a b/я+", true), "a%20b/%D1%8F%2B");
    }
}
