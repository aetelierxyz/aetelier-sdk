use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub const CLIENT_ID_MAX: usize = 36;
pub const PREFIX_MAX: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientIdError {
    PrefixTooLong,
    PrefixCharacter,
}

impl fmt::Display for ClientIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PrefixTooLong => {
                write!(
                    f,
                    "a client id prefix holds at most {PREFIX_MAX} characters"
                )
            }
            Self::PrefixCharacter => {
                f.write_str("a client id prefix holds ASCII letters and digits only")
            }
        }
    }
}

impl std::error::Error for ClientIdError {}

#[derive(Debug)]
pub struct ClientIdMint {
    prefix: String,
    epoch_ms: u64,
    next: AtomicU64,
}

impl ClientIdMint {
    pub fn new(prefix: impl Into<String>) -> Result<Self, ClientIdError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok())
            .unwrap_or(0);
        Self::starting_at(prefix, now)
    }

    pub fn starting_at(
        prefix: impl Into<String>,
        epoch_ms: u64,
    ) -> Result<Self, ClientIdError> {
        let prefix = prefix.into();
        if prefix.len() > PREFIX_MAX {
            return Err(ClientIdError::PrefixTooLong);
        }
        if !prefix.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Err(ClientIdError::PrefixCharacter);
        }
        Ok(Self {
            prefix,
            epoch_ms,
            next: AtomicU64::new(0),
        })
    }

    pub fn next_id(&self) -> String {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        format!("{}{:011x}{:x}", self.prefix, self.epoch_ms, n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn ids_are_distinct_alphanumeric_and_within_the_length() {
        let mint = ClientIdMint::starting_at("grid", 1_764_600_000_000).unwrap();
        let ids: Vec<String> = (0..1000).map(|_| mint.next_id()).collect();
        assert_eq!(ids.iter().collect::<HashSet<_>>().len(), 1000);
        assert_eq!(ids[0], "grid19ada5b2e000");
        assert_eq!(ids[1], "grid19ada5b2e001");
        assert!(ids.iter().all(|id| id.len() <= CLIENT_ID_MAX));
        assert!(
            ids.iter()
                .all(|id| id.chars().all(|c| c.is_ascii_alphanumeric()))
        );
    }

    #[test]
    fn two_starts_never_share_an_id() {
        let first = ClientIdMint::starting_at("a", 0x1000).unwrap();
        let second = ClientIdMint::starting_at("a", 0x1001).unwrap();
        let mut seen = HashSet::new();
        for _ in 0..300 {
            assert!(seen.insert(first.next_id()));
            assert!(seen.insert(second.next_id()));
        }
    }

    #[test]
    fn the_longest_prefix_still_fits_and_bad_prefixes_are_refused() {
        let mint = ClientIdMint::starting_at("abcdefghijkl", u64::MAX >> 20).unwrap();
        assert!(mint.next_id().len() <= CLIENT_ID_MAX);
        assert_eq!(
            ClientIdMint::starting_at("abcdefghijklm", 0).unwrap_err(),
            ClientIdError::PrefixTooLong
        );
        assert_eq!(
            ClientIdMint::starting_at("a-b", 0).unwrap_err(),
            ClientIdError::PrefixCharacter
        );
        assert!(ClientIdMint::new("").is_ok());
    }
}
