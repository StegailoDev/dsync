//! Internal error type: a message with an optional context chain, what kind of
//! error it is, and a hint.
//!
//! [`crate::Error`] is what callers of the library see. This one
//! intentionally does not implement `std::error::Error`, which allows a
//! blanket `From<E: std::error::Error>` conversion so `?` works everywhere
//! without pulling in an error-handling crate.

use std::error::Error as StdError;
use std::fmt;
use std::io;

/// What sort of thing went wrong, for programs that want to react to it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// Options or places that make no sense, or not together.
    Usage,
    /// A file, bucket or host does not exist.
    NotFound,
    PermissionDenied,
    /// A wrong token, key, password or fingerprint, or none.
    Authentication,
    /// The other side cannot be reached, or the connection broke for good.
    Connection,
    /// `dsync` could not be started on the other computer.
    NotInstalled,
    /// The other side runs a version that cannot do this.
    Incompatible,
    /// Something is in the way, or both sides have changed.
    Conflict,
    /// Contents do not match their checksum.
    Corrupt,
    DiskFull,
    /// The caller did not want it any more, see [`Cancel`](crate::Cancel).
    Cancelled,
    #[default]
    Other,
}

const KINDS: [(ErrorKind, &str); 12] = [
    (ErrorKind::Usage, "usage"),
    (ErrorKind::NotFound, "not_found"),
    (ErrorKind::PermissionDenied, "permission_denied"),
    (ErrorKind::Authentication, "authentication"),
    (ErrorKind::Connection, "connection"),
    (ErrorKind::NotInstalled, "not_installed"),
    (ErrorKind::Incompatible, "incompatible"),
    (ErrorKind::Conflict, "conflict"),
    (ErrorKind::Corrupt, "corrupt"),
    (ErrorKind::DiskFull, "disk_full"),
    (ErrorKind::Cancelled, "cancelled"),
    (ErrorKind::Other, "other"),
];

impl ErrorKind {
    /// The name in lower case, such as `not_found`. It never changes.
    pub fn as_str(self) -> &'static str {
        let entry = KINDS.iter().find(|(kind, _)| *kind == self);
        entry.map_or("other", |(_, name)| name)
    }

    pub(crate) fn from_name(name: &str) -> Self {
        let entry = KINDS.iter().find(|(_, n)| *n == name);
        entry.map_or(Self::Other, |(kind, _)| *kind)
    }

    /// Looks for something known in what an error is made of.
    fn of(error: &(dyn StdError + 'static)) -> Self {
        let mut next = Some(error);
        while let Some(e) = next {
            if let Some(e) = e.downcast_ref::<crate::Error>() {
                return e.kind();
            }
            if let Some(e) = e.downcast_ref::<io::Error>() {
                match Self::of_io(e) {
                    Self::Other => {}
                    kind => return kind,
                }
            }
            if e.is::<quinn::ConnectionError>() || e.is::<hyper::Error>() {
                return Self::Connection;
            }
            next = e.source();
        }
        Self::Other
    }

    fn of_io(e: &io::Error) -> Self {
        use io::ErrorKind::*;
        match e.kind() {
            NotFound => Self::NotFound,
            PermissionDenied | ReadOnlyFilesystem => Self::PermissionDenied,
            StorageFull | QuotaExceeded => Self::DiskFull,
            ConnectionRefused | ConnectionReset | ConnectionAborted | NotConnected | TimedOut
            | HostUnreachable | NetworkUnreachable | NetworkDown | BrokenPipe | UnexpectedEof => {
                Self::Connection
            }
            NotADirectory | IsADirectory | AlreadyExists | DirectoryNotEmpty => Self::Conflict,
            // It may only be a wrapper.
            _ => match e.get_ref() {
                Some(inner) => Self::of(inner),
                None => Self::Other,
            },
        }
    }
}

pub struct Error {
    msg: String,
    kind: ErrorKind,
    /// What may help.
    hint: Option<String>,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn new(msg: impl Into<String>) -> Self {
        Self {
            msg: msg.into(),
            kind: ErrorKind::Other,
            hint: None,
        }
    }

    pub fn message(&self) -> &str {
        &self.msg
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub fn of(self, kind: ErrorKind) -> Self {
        Self { kind, ..self }
    }

    pub fn hint(self, hint: impl Into<String>) -> Self {
        Self {
            hint: Some(hint.into()),
            ..self
        }
    }

    /// Message and hint on one line, for warnings.
    pub fn full(&self) -> String {
        match &self.hint {
            Some(hint) => format!("{} ({hint})", self.msg),
            None => self.msg.clone(),
        }
    }

    pub fn context(self, ctx: impl fmt::Display) -> Self {
        Self {
            msg: format!("{ctx}: {}", self.msg),
            ..self
        }
    }

    /// Message, kind and hint.
    pub fn parts(self) -> (String, ErrorKind, Option<String>) {
        (self.msg, self.kind, self.hint)
    }

    /// For the other side, which reads it with [`Self::from_text`].
    pub fn to_text(&self) -> String {
        let hint = self.hint.as_deref().unwrap_or_default();
        format!("{}\0{hint}\0{}", self.kind.as_str(), self.msg)
    }

    pub fn from_text(text: &str) -> Self {
        let mut parts = text.splitn(3, '\0');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(kind), Some(hint), Some(msg)) => Self {
                msg: msg.to_string(),
                kind: ErrorKind::from_name(kind),
                hint: Some(hint.to_string()).filter(|h| !h.is_empty()),
            },
            _ => Self::new(text),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl<E: StdError + 'static> From<E> for Error {
    fn from(error: E) -> Self {
        let kind = ErrorKind::of(&error);
        let ours = (&error as &(dyn StdError + 'static)).downcast_ref::<crate::Error>();
        let hint = ours.and_then(|e| e.hint()).map(str::to_string);
        Self {
            hint,
            ..Self::new(error.to_string()).of(kind)
        }
    }
}

pub trait Context<T> {
    fn with_ctx<C: fmt::Display, F: FnOnce() -> C>(self, f: F) -> Result<T>;
}

impl<T, E: Into<Error>> Context<T> for std::result::Result<T, E> {
    fn with_ctx<C: fmt::Display, F: FnOnce() -> C>(self, f: F) -> Result<T> {
        self.map_err(|e| e.into().context(f()))
    }
}

impl<T> Context<T> for Option<T> {
    fn with_ctx<C: fmt::Display, F: FnOnce() -> C>(self, f: F) -> Result<T> {
        self.ok_or_else(|| Error::new(f().to_string()))
    }
}

macro_rules! err {
    ($($t:tt)*) => { $crate::error::Error::new(format!($($t)*)) };
}

macro_rules! bail {
    ($($t:tt)*) => { return Err($crate::err!($($t)*)) };
}

/// An error that follows from the end of a connection or a session, so that what
/// the other side says about it is more interesting.
macro_rules! gone {
    ($($t:tt)*) => { $crate::err!($($t)*).of($crate::ErrorKind::Connection) };
}

/// Returns an error about options or places that make no sense.
macro_rules! misuse {
    ($($t:tt)*) => { return Err($crate::err!($($t)*).of($crate::ErrorKind::Usage)) };
}

pub(crate) use {bail, err, gone, misuse};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds() {
        let missing = std::fs::File::open("does/not/exist").map_err(Error::from);
        let e = missing
            .err()
            .unwrap()
            .context("cannot read it")
            .hint("look");
        assert_eq!(e.kind, ErrorKind::NotFound);
        assert!(e.msg.starts_with("cannot read it: "));
        let wrapped = io::Error::other(io::Error::from(io::ErrorKind::StorageFull));
        assert_eq!(Error::from(wrapped).kind, ErrorKind::DiskFull);
        // It survives the way to the other side, and the public type.
        let there = Error::from_text(&Error::from(crate::Error::from(e)).to_text());
        assert_eq!(there.kind, ErrorKind::NotFound);
        assert_eq!(there.hint.as_deref(), Some("look"));
        assert!(there.msg.starts_with("cannot read it: "));
        assert_eq!(Error::from_text("plain").msg, "plain");
        for (kind, name) in KINDS {
            assert_eq!(ErrorKind::from_name(name), kind);
        }
    }
}
