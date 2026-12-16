//! Watch options: what to watch, from which revision, and what etcd
//! filters on its side.
//!
//! The options validate against the key before anything is sent to etcd —
//! an unusable range or revision is a caller bug, not a server condition.

use etcd_client;
use etcd_client::WatchFilterType;

use crate::error::Error;

/// The options of one watch: key or range or prefix, the starting
/// revision, the previous pair in events, and server-side filters.
///
/// Everything except the watched key itself is optional; the default
/// watches the key starting from the moment of the call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WatchOptions {
    /// The end of the half-open range `[key, range_end)`; the zero byte
    /// means "all keys from the key". Exclusive with `prefix`.
    pub range_end: Option<Vec<u8>>,
    /// Watch every key with the prefix `key`. Exclusive with `range_end`.
    pub prefix: bool,
    /// The revision to watch from, inclusive; `None` watches from the
    /// moment of the call. Must be positive.
    pub start_revision: Option<i64>,
    /// Attach the pair as it was before the event to every event; absent
    /// when etcd has already compacted it.
    pub prev_kv: bool,
    /// Drop put events on the etcd side.
    pub no_put: bool,
    /// Drop delete events on the etcd side.
    pub no_delete: bool,
}

impl WatchOptions {
    /// Reject the combinations etcd would silently accept but that cannot
    /// match anything, and the values that are always caller bugs:
    /// `prefix` together with `range_end`, a range end that does not
    /// exceed the key (the zero byte excepted), and a non-positive start
    /// revision.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] before anything is sent to etcd.
    pub fn validate(&self, key: &[u8]) -> Result<(), Error> {
        if self.prefix && self.range_end.is_some() {
            return Err(Error::InvalidArgument(
                "watch options `prefix` and `range_end` are mutually exclusive".to_string(),
            ));
        }
        if let Some(end) = &self.range_end {
            // The zero byte is the protocol's "all keys from the key".
            if end.as_slice() != b"\x00" && end.as_slice() <= key {
                return Err(Error::InvalidArgument(format!(
                    "watch `range_end` must be lexicographically greater than the key \
                     (or the zero byte for all keys from the key): \
                     key {:?}, range_end {:?}",
                    String::from_utf8_lossy(key),
                    String::from_utf8_lossy(end),
                )));
            }
        }
        if let Some(revision) = self.start_revision
            && revision < 1
        {
            return Err(Error::InvalidArgument(
                "watch `start_revision` must be a positive revision".to_string(),
            ));
        }
        Ok(())
    }

    /// The options of the client crate; the key itself goes with the watch
    /// call, the crate builds the wire range from the pair.
    pub fn to_crate(&self) -> etcd_client::WatchOptions {
        let mut options = etcd_client::WatchOptions::new();
        if self.prefix {
            options = options.with_prefix();
        }
        if let Some(end) = &self.range_end {
            options = options.with_range(end.clone());
        }
        if let Some(revision) = self.start_revision {
            options = options.with_start_revision(revision);
        }
        if self.prev_kv {
            options = options.with_prev_key();
        }
        let mut filters = Vec::new();
        if self.no_put {
            filters.push(WatchFilterType::NoPut);
        }
        if self.no_delete {
            filters.push(WatchFilterType::NoDelete);
        }
        if !filters.is_empty() {
            options = options.with_filters(filters);
        }
        options
    }
}

#[cfg(test)]
mod tests {
    use super::WatchOptions;
    use crate::error::Error;
    use etcd_client::WatchOptions as CrateOptions;

    /// The client crate does not re-export its wire request types (only
    /// the responses are public under `pub-response-field`), but its
    /// `WatchOptions` derives `Debug` over the private wire request and
    /// the key range: the mapping is checked through that rendering. The
    /// real wire semantics — prefix end keys, the zero byte, filters —
    /// are exercised end to end in the integration suite.
    fn debug_of(options: &WatchOptions) -> String {
        let crate_options: CrateOptions = options.to_crate();
        format!("{crate_options:?}")
    }

    #[test]
    fn defaults_watch_the_key_from_now() {
        let options = WatchOptions::default();
        options.validate(b"key").expect("defaults are valid");
        let rendered = debug_of(&options);
        assert!(rendered.contains("start_revision: 0"), "{rendered}");
        assert!(rendered.contains("prev_kv: false"), "{rendered}");
        assert!(rendered.contains("filters: []"), "{rendered}");
        assert!(rendered.contains("progress_notify: false"), "{rendered}");
        assert!(rendered.contains("fragment: false"), "{rendered}");
        assert!(rendered.contains("with_prefix: false"), "{rendered}");
    }

    #[test]
    fn prefix_sets_the_prefix_flag() {
        let options = WatchOptions {
            prefix: true,
            ..Default::default()
        };
        options.validate(b"user/").expect("a prefix is valid");
        assert!(
            debug_of(&options).contains("with_prefix: true"),
            "the prefix flag must reach the crate options"
        );
    }

    #[test]
    fn range_end_passes_through_and_clears_the_prefix_flag() {
        let options = WatchOptions {
            range_end: Some(b"userz".to_vec()),
            ..Default::default()
        };
        options.validate(b"user/").expect("a range is valid");
        let rendered = debug_of(&options);
        let expected = format!("range_end: {:?}", b"userz".to_vec());
        assert!(rendered.contains(&expected), "{rendered}");
        assert!(rendered.contains("with_prefix: false"), "{rendered}");
    }

    #[test]
    fn the_zero_byte_range_end_means_all_keys_from_the_key() {
        let options = WatchOptions {
            range_end: Some(b"\x00".to_vec()),
            ..Default::default()
        };
        options
            .validate(b"anything")
            .expect("the zero byte is valid");
        let expected = format!("range_end: {:?}", b"\x00".to_vec());
        assert!(debug_of(&options).contains(&expected));
    }

    #[test]
    fn revision_prev_kv_and_filters_reach_the_options() {
        let options = WatchOptions {
            start_revision: Some(42),
            prev_kv: true,
            no_put: true,
            no_delete: true,
            ..Default::default()
        };
        options.validate(b"k").expect("the options are valid");
        let rendered = debug_of(&options);
        assert!(rendered.contains("start_revision: 42"), "{rendered}");
        assert!(rendered.contains("prev_kv: true"), "{rendered}");
        // NOPUT is 0, NODELETE is 1 on the wire; prost renders the names.
        assert!(
            rendered.contains("filters: [Noput, Nodelete]"),
            "{rendered}"
        );
    }

    #[test]
    fn only_no_put_filters_puts() {
        let options = WatchOptions {
            no_put: true,
            ..Default::default()
        };
        options.validate(b"k").expect("the options are valid");
        assert!(debug_of(&options).contains("filters: [Noput]"));
    }

    #[test]
    fn only_no_delete_filters_deletes() {
        let options = WatchOptions {
            no_delete: true,
            ..Default::default()
        };
        options.validate(b"k").expect("the options are valid");
        assert!(debug_of(&options).contains("filters: [Nodelete]"));
    }

    #[test]
    fn prefix_and_range_end_are_mutually_exclusive() {
        let options = WatchOptions {
            prefix: true,
            range_end: Some(b"zz".to_vec()),
            ..Default::default()
        };
        let err = options.validate(b"k").expect_err("must be rejected");
        assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
    }

    #[test]
    fn an_empty_range_or_inverted_range_is_invalid() {
        for (key, end) in [
            (b"key".as_slice(), b"key".as_slice()), // equal
            (b"key".as_slice(), b"jey".as_slice()), // before the key
            (b"key".as_slice(), b"".as_slice()),    // empty: only the key
        ] {
            let options = WatchOptions {
                range_end: Some(end.to_vec()),
                ..Default::default()
            };
            let err = options
                .validate(key)
                .expect_err("an unusable range must be rejected");
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
    }

    #[test]
    fn a_non_positive_start_revision_is_invalid() {
        for revision in [0, -1] {
            let options = WatchOptions {
                start_revision: Some(revision),
                ..Default::default()
            };
            let err = options
                .validate(b"k")
                .expect_err("a non-positive revision must be rejected");
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
    }
}
