//! Shared validation of key-range selectors, used by watch, ranged reads,
//! deletions and (later) transaction operations.
//!
//! etcd silently accepts some of these shapes although they cannot match
//! anything, and an unusable range is a caller bug rather than a server
//! condition — the check runs before anything is sent.

use crate::error::Error;

/// The protocol's "all keys from the key" marker.
const ALL_FROM_KEY: &[u8] = b"\x00";

/// Validate the range selectors of one operation over its key: `prefix`
/// and an explicit `range_end` are mutually exclusive, and a `range_end`
/// that does not exceed the key selects an empty range — except the zero
/// byte, which means "all keys from the key".
///
/// # Errors
/// [`Error::InvalidArgument`] before anything is sent to etcd.
pub(crate) fn validate_range(
    key: &[u8],
    range_end: Option<&[u8]>,
    prefix: bool,
) -> Result<(), Error> {
    if prefix && range_end.is_some() {
        return Err(Error::InvalidArgument(
            "options `prefix` and `range_end` are mutually exclusive".to_string(),
        ));
    }
    if let Some(end) = range_end
        && end != ALL_FROM_KEY
        && end <= key
    {
        return Err(Error::InvalidArgument(format!(
            "`range_end` must be lexicographically greater than the key \
             (or the zero byte for all keys from the key): \
             key {:?}, range_end {:?}",
            String::from_utf8_lossy(key),
            String::from_utf8_lossy(end),
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::validate_range;
    use crate::error::Error;

    fn kind(result: Result<(), Error>) -> &'static str {
        match result {
            Ok(()) => "ok",
            Err(Error::InvalidArgument(_)) => "invalid_argument",
            Err(err) => panic!("unexpected error: {err:?}"),
        }
    }

    #[test]
    fn a_plain_key_and_a_valid_range_pass() {
        assert_eq!(kind(validate_range(b"key", None, false)), "ok");
        assert_eq!(kind(validate_range(b"key", Some(b"kez"), false)), "ok");
        assert_eq!(kind(validate_range(b"key", Some(b"\x00"), false)), "ok");
        assert_eq!(kind(validate_range(b"key/", None, true)), "ok");
    }

    #[test]
    fn prefix_and_range_end_are_mutually_exclusive() {
        let err = validate_range(b"key", Some(b"kez"), true).unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)));
    }

    #[test]
    fn an_empty_range_is_rejected_except_the_zero_byte() {
        assert_eq!(
            kind(validate_range(b"key", Some(b"key"), false)),
            "invalid_argument"
        );
        assert_eq!(
            kind(validate_range(b"key", Some(b"k"), false)),
            "invalid_argument"
        );
        // The zero byte is the protocol's "all keys from the key".
        assert_eq!(kind(validate_range(b"key", Some(b"\x00"), false)), "ok");
    }
}
