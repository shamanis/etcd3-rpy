//! KV operation options: what a put attaches, which keys a read or a
//! delete covers, and how a read sorts and trims its answer.
//!
//! Like the watch options, everything validates against the key and the
//! values before anything is sent to etcd — an unusable argument is a
//! caller bug, not a server condition, and several shapes etcd would
//! silently misread (`revision <= 0` as "now", a negative limit as "no
//! limit") are rejected instead. The structures stay plain data so the
//! transaction operations can reuse them as-is.

use etcd_client;
use etcd_client::{SortOrder as CrateSortOrder, SortTarget as CrateSortTarget};

use crate::error::Error;
use crate::range::validate_range;

/// The direction of a sorted read; the names match the etcd protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SortOrder {
    /// The server default: keys in lexicographic order, no extra sort pass.
    #[default]
    None,
    Ascend,
    Descend,
}

impl SortOrder {
    /// Parse the protocol name as the user passes it; an unknown name is
    /// a caller bug rejected before anything is sent.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a name outside `NONE`/`ASCEND`/`DESCEND`.
    pub fn parse(name: &str) -> Result<Self, Error> {
        match name {
            "NONE" => Ok(SortOrder::None),
            "ASCEND" => Ok(SortOrder::Ascend),
            "DESCEND" => Ok(SortOrder::Descend),
            other => Err(Error::InvalidArgument(format!(
                "unknown sort_order {other:?}: expected NONE, ASCEND or DESCEND"
            ))),
        }
    }

    fn to_crate(self) -> CrateSortOrder {
        match self {
            SortOrder::None => CrateSortOrder::None,
            SortOrder::Ascend => CrateSortOrder::Ascend,
            SortOrder::Descend => CrateSortOrder::Descend,
        }
    }
}

/// The key-value field a sorted read orders by; the names match the etcd
/// protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SortTarget {
    #[default]
    Key,
    Version,
    Create,
    Mod,
    Value,
}

impl SortTarget {
    /// Parse the protocol name as the user passes it.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a name outside
    /// `KEY`/`VERSION`/`CREATE`/`MOD`/`VALUE`.
    pub fn parse(name: &str) -> Result<Self, Error> {
        match name {
            "KEY" => Ok(SortTarget::Key),
            "VERSION" => Ok(SortTarget::Version),
            "CREATE" => Ok(SortTarget::Create),
            "MOD" => Ok(SortTarget::Mod),
            "VALUE" => Ok(SortTarget::Value),
            other => Err(Error::InvalidArgument(format!(
                "unknown sort_target {other:?}: expected KEY, VERSION, CREATE, MOD or VALUE"
            ))),
        }
    }

    fn to_crate(self) -> CrateSortTarget {
        match self {
            SortTarget::Key => CrateSortTarget::Key,
            SortTarget::Version => CrateSortTarget::Version,
            SortTarget::Create => CrateSortTarget::Create,
            SortTarget::Mod => CrateSortTarget::Mod,
            SortTarget::Value => CrateSortTarget::Value,
        }
    }
}

/// The end of the range covering every key with the given prefix: the
/// prefix with its last byte below `0xFF` incremented, carrying over the
/// trailing bytes equal to `0xFF`; a prefix of only `0xFF` bytes covers
/// the whole key space, and the zero byte stands for it.
///
/// This is what etcd itself builds for a prefix selector; handing it to
/// the caller lets them page through a prefix with an explicit range.
///
/// # Errors
/// [`Error::InvalidArgument`] for an empty prefix.
pub fn prefix_range_end(prefix: &[u8]) -> Result<Vec<u8>, Error> {
    if prefix.is_empty() {
        return Err(Error::InvalidArgument(
            "the prefix must not be empty".to_string(),
        ));
    }
    let mut end = prefix.to_vec();
    for index in (0..end.len()).rev() {
        if end[index] < 0xFF {
            end[index] += 1;
            end.truncate(index + 1);
            return Ok(end);
        }
    }
    Ok(vec![0])
}

/// The options of a put: the lease to attach and what to keep from the
/// stored pair.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PutOptions {
    /// Attach the key to this lease; 0 keeps the key lease-free.
    pub lease: i64,
    /// Return the pair as it was before the put in the response.
    pub prev_kv: bool,
    /// Keep the stored value instead of the passed one; the value
    /// argument must then be empty.
    pub ignore_value: bool,
    /// Keep the stored lease; `lease` must then be 0.
    pub ignore_lease: bool,
}

impl PutOptions {
    /// # Errors
    /// [`Error::InvalidArgument`] for a negative lease, a value passed
    /// together with `ignore_value`, or a lease passed together with
    /// `ignore_lease`.
    pub fn validate(&self, value: &[u8]) -> Result<(), Error> {
        if self.lease < 0 {
            return Err(Error::InvalidArgument(
                "put `lease` must not be negative".to_string(),
            ));
        }
        if self.ignore_value && !value.is_empty() {
            return Err(Error::InvalidArgument(
                "put `ignore_value` keeps the stored value, so `value` must be empty".to_string(),
            ));
        }
        if self.ignore_lease && self.lease != 0 {
            return Err(Error::InvalidArgument(
                "put `ignore_lease` keeps the stored lease, so `lease` must be 0".to_string(),
            ));
        }
        Ok(())
    }

    /// The options of the client crate; the key and the value travel with
    /// the call itself.
    pub fn to_crate(&self) -> etcd_client::PutOptions {
        let mut options = etcd_client::PutOptions::new();
        if self.lease != 0 {
            options = options.with_lease(self.lease);
        }
        if self.prev_kv {
            options = options.with_prev_key();
        }
        if self.ignore_value {
            options = options.with_ignore_value();
        }
        if self.ignore_lease {
            options = options.with_ignore_lease();
        }
        options
    }
}

/// The options of a read: which keys the range covers, the point in time,
/// and the shape of the answer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GetOptions {
    /// The end of the half-open range `[key, range_end)`; the zero byte
    /// means "all keys from the key". Exclusive with `prefix`.
    pub range_end: Option<Vec<u8>>,
    /// Read every key with the prefix `key`. Exclusive with `range_end`.
    pub prefix: bool,
    /// Return at most this many pairs; `None` returns them all.
    pub limit: Option<i64>,
    /// Read the store as of this revision; `None` reads the current
    /// state. Must be positive.
    pub revision: Option<i64>,
    /// The direction of the sorted read; the server sorts the whole range
    /// before the limit is applied.
    pub sort_order: SortOrder,
    /// The field the sorted read orders by.
    pub sort_target: SortTarget,
    /// Let etcd serve the read locally, without consensus; possibly
    /// stale, but cheaper.
    pub serializable: bool,
    /// Return pairs without their values.
    pub keys_only: bool,
    /// Return only the number of keys in the range, no pairs.
    pub count_only: bool,
    /// Keep only pairs whose `mod_revision` is at least this.
    pub min_mod_revision: Option<i64>,
    /// Keep only pairs whose `mod_revision` is at most this.
    pub max_mod_revision: Option<i64>,
    /// Keep only pairs whose `create_revision` is at least this.
    pub min_create_revision: Option<i64>,
    /// Keep only pairs whose `create_revision` is at most this.
    pub max_create_revision: Option<i64>,
}

impl GetOptions {
    /// # Errors
    /// [`Error::InvalidArgument`] for an unusable range, a non-positive
    /// revision, a negative limit or revision bound.
    pub fn validate(&self, key: &[u8]) -> Result<(), Error> {
        validate_range(key, self.range_end.as_deref(), self.prefix)?;
        if let Some(revision) = self.revision
            && revision < 1
        {
            return Err(Error::InvalidArgument(
                "read `revision` must be a positive revision".to_string(),
            ));
        }
        if let Some(limit) = self.limit
            && limit < 0
        {
            return Err(Error::InvalidArgument(
                "read `limit` must not be negative".to_string(),
            ));
        }
        for (name, bound) in [
            ("min_mod_revision", self.min_mod_revision),
            ("max_mod_revision", self.max_mod_revision),
            ("min_create_revision", self.min_create_revision),
            ("max_create_revision", self.max_create_revision),
        ] {
            if let Some(bound) = bound
                && bound < 0
            {
                return Err(Error::InvalidArgument(format!(
                    "read `{name}` must not be negative"
                )));
            }
        }
        Ok(())
    }

    /// The options of the client crate; the key travels with the call.
    pub fn to_crate(&self) -> etcd_client::GetOptions {
        let mut options = etcd_client::GetOptions::new();
        if self.prefix {
            options = options.with_prefix();
        }
        if let Some(end) = &self.range_end {
            options = options.with_range(end.clone());
        }
        if let Some(limit) = self.limit {
            options = options.with_limit(limit);
        }
        if let Some(revision) = self.revision {
            options = options.with_revision(revision);
        }
        if self.sort_order != SortOrder::None {
            options = options.with_sort(self.sort_target.to_crate(), self.sort_order.to_crate());
        }
        if self.serializable {
            options = options.with_serializable();
        }
        if self.keys_only {
            options = options.with_keys_only();
        }
        if self.count_only {
            options = options.with_count_only();
        }
        if let Some(bound) = self.min_mod_revision {
            options = options.with_min_mod_revision(bound);
        }
        if let Some(bound) = self.max_mod_revision {
            options = options.with_max_mod_revision(bound);
        }
        if let Some(bound) = self.min_create_revision {
            options = options.with_min_create_revision(bound);
        }
        if let Some(bound) = self.max_create_revision {
            options = options.with_max_create_revision(bound);
        }
        options
    }
}

/// The options of a delete: which keys the range covers, and whether the
/// removed pairs come back in the response.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeleteOptions {
    /// The end of the half-open range `[key, range_end)`; the zero byte
    /// means "all keys from the key". Exclusive with `prefix`.
    pub range_end: Option<Vec<u8>>,
    /// Delete every key with the prefix `key`. Exclusive with `range_end`.
    pub prefix: bool,
    /// Return the removed pairs in the response.
    pub prev_kv: bool,
}

impl DeleteOptions {
    /// # Errors
    /// [`Error::InvalidArgument`] for an unusable range.
    pub fn validate(&self, key: &[u8]) -> Result<(), Error> {
        validate_range(key, self.range_end.as_deref(), self.prefix)
    }

    /// The options of the client crate; the key travels with the call.
    pub fn to_crate(&self) -> etcd_client::DeleteOptions {
        let mut options = etcd_client::DeleteOptions::new();
        if self.prefix {
            options = options.with_prefix();
        }
        if let Some(end) = &self.range_end {
            options = options.with_range(end.clone());
        }
        if self.prev_kv {
            options = options.with_prev_key();
        }
        options
    }
}

/// The options of a compaction.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionOptions {
    /// Wait until etcd has physically removed the compacted entries from
    /// its storage, not just marked them superseded.
    pub physical: bool,
}

impl CompactionOptions {
    /// The options of the client crate; the revision travels with the call.
    pub fn to_crate(&self) -> etcd_client::CompactionOptions {
        let mut options = etcd_client::CompactionOptions::new();
        if self.physical {
            options = options.with_physical();
        }
        options
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CompactionOptions, DeleteOptions, GetOptions, PutOptions, SortOrder, SortTarget,
        prefix_range_end,
    };
    use crate::error::Error;

    fn kind(result: Result<(), Error>) -> &'static str {
        match result {
            Ok(()) => "ok",
            Err(Error::InvalidArgument(_)) => "invalid_argument",
            Err(err) => panic!("unexpected error: {err:?}"),
        }
    }

    #[test]
    fn sort_names_parse_and_reject_the_unknown() {
        assert_eq!(SortOrder::parse("NONE").unwrap(), SortOrder::None);
        assert_eq!(SortOrder::parse("ASCEND").unwrap(), SortOrder::Ascend);
        assert_eq!(SortOrder::parse("DESCEND").unwrap(), SortOrder::Descend);
        assert_eq!(SortTarget::parse("KEY").unwrap(), SortTarget::Key);
        assert_eq!(SortTarget::parse("MOD").unwrap(), SortTarget::Mod);
        assert!(matches!(
            SortOrder::parse("descend"),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            SortTarget::parse("SIZE"),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn prefix_range_end_increments_the_last_byte_below_ff() {
        assert_eq!(prefix_range_end(b"abc").unwrap(), b"abd");
        assert_eq!(prefix_range_end(b"ab\xff").unwrap(), b"ac");
        assert_eq!(prefix_range_end(b"\xff").unwrap(), b"\x00");
        assert_eq!(prefix_range_end(b"\xff\xff").unwrap(), b"\x00");
        assert!(matches!(
            prefix_range_end(b""),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn put_options_reject_impossible_combinations() {
        PutOptions::default()
            .validate(b"v")
            .expect("defaults are valid");
        assert_eq!(
            kind(
                PutOptions {
                    lease: -1,
                    ..Default::default()
                }
                .validate(b"v")
            ),
            "invalid_argument"
        );
        assert_eq!(
            kind(
                PutOptions {
                    ignore_value: true,
                    ..Default::default()
                }
                .validate(b"v")
            ),
            "invalid_argument"
        );
        PutOptions {
            ignore_value: true,
            ..Default::default()
        }
        .validate(b"")
        .expect("an empty value goes with ignore_value");
        assert_eq!(
            kind(
                PutOptions {
                    ignore_lease: true,
                    lease: 5,
                    ..Default::default()
                }
                .validate(b"")
            ),
            "invalid_argument"
        );
        PutOptions {
            ignore_lease: true,
            ..Default::default()
        }
        .validate(b"")
        .expect("ignore_lease with lease 0 is valid");
    }

    #[test]
    fn put_options_reach_the_crate_request() {
        let rendered = format!(
            "{:?}",
            PutOptions {
                lease: 77,
                prev_kv: true,
                ignore_value: true,
                ignore_lease: false,
            }
            .to_crate()
        );
        assert!(rendered.contains("lease: 77"), "{rendered}");
        assert!(rendered.contains("prev_kv: true"), "{rendered}");
        assert!(rendered.contains("ignore_value: true"), "{rendered}");
        assert!(rendered.contains("ignore_lease: false"), "{rendered}");
        let default = format!("{:?}", PutOptions::default().to_crate());
        assert!(default.contains("lease: 0"), "{default}");
        assert!(default.contains("prev_kv: false"), "{default}");
    }

    #[test]
    fn get_options_reject_unusable_values() {
        GetOptions::default()
            .validate(b"key")
            .expect("defaults are valid");
        assert_eq!(
            kind(
                GetOptions {
                    prefix: true,
                    range_end: Some(b"kez".to_vec()),
                    ..Default::default()
                }
                .validate(b"key")
            ),
            "invalid_argument"
        );
        assert_eq!(
            kind(
                GetOptions {
                    range_end: Some(b"key".to_vec()),
                    ..Default::default()
                }
                .validate(b"key")
            ),
            "invalid_argument"
        );
        assert_eq!(
            kind(
                GetOptions {
                    revision: Some(0),
                    ..Default::default()
                }
                .validate(b"key")
            ),
            "invalid_argument"
        );
        assert_eq!(
            kind(
                GetOptions {
                    limit: Some(-1),
                    ..Default::default()
                }
                .validate(b"key")
            ),
            "invalid_argument"
        );
        assert_eq!(
            kind(
                GetOptions {
                    min_mod_revision: Some(-1),
                    ..Default::default()
                }
                .validate(b"key")
            ),
            "invalid_argument"
        );
        assert_eq!(
            kind(
                GetOptions {
                    max_create_revision: Some(-1),
                    ..Default::default()
                }
                .validate(b"key")
            ),
            "invalid_argument"
        );
    }

    #[test]
    fn get_options_reach_the_crate_request() {
        let rendered = format!(
            "{:?}",
            GetOptions {
                prefix: true,
                limit: Some(2),
                revision: Some(5),
                sort_order: SortOrder::Descend,
                sort_target: SortTarget::Version,
                serializable: true,
                keys_only: true,
                count_only: true,
                min_mod_revision: Some(3),
                ..Default::default()
            }
            .to_crate()
        );
        assert!(rendered.contains("with_prefix: true"), "{rendered}");
        assert!(rendered.contains("limit: 2"), "{rendered}");
        assert!(rendered.contains("revision: 5"), "{rendered}");
        assert!(rendered.contains("sort_order: Descend"), "{rendered}");
        assert!(rendered.contains("sort_target: Version"), "{rendered}");
        assert!(rendered.contains("serializable: true"), "{rendered}");
        assert!(rendered.contains("keys_only: true"), "{rendered}");
        assert!(rendered.contains("count_only: true"), "{rendered}");
        assert!(rendered.contains("min_mod_revision: 3"), "{rendered}");
    }

    #[test]
    fn get_options_pass_a_range_end_to_the_crate() {
        let rendered = format!(
            "{:?}",
            GetOptions {
                range_end: Some(b"zz".to_vec()),
                ..Default::default()
            }
            .to_crate()
        );
        assert!(rendered.contains("range_end: [122, 122]"), "{rendered}");
        let default = format!("{:?}", GetOptions::default().to_crate());
        assert!(default.contains("with_prefix: false"), "{default}");
        assert!(default.contains("limit: 0"), "{default}");
        assert!(default.contains("sort_order: None"), "{default}");
    }

    #[test]
    fn delete_options_validate_the_range_and_reach_the_crate() {
        DeleteOptions::default()
            .validate(b"key")
            .expect("defaults are valid");
        assert_eq!(
            kind(
                DeleteOptions {
                    prefix: true,
                    range_end: Some(b"kez".to_vec()),
                    ..Default::default()
                }
                .validate(b"key")
            ),
            "invalid_argument"
        );
        assert_eq!(
            kind(
                DeleteOptions {
                    range_end: Some(b"k".to_vec()),
                    ..Default::default()
                }
                .validate(b"key")
            ),
            "invalid_argument"
        );
        let rendered = format!(
            "{:?}",
            DeleteOptions {
                prefix: true,
                prev_kv: true,
                ..Default::default()
            }
            .to_crate()
        );
        assert!(rendered.contains("with_prefix: true"), "{rendered}");
        assert!(rendered.contains("prev_kv: true"), "{rendered}");
    }

    #[test]
    fn compaction_options_carry_the_physical_flag() {
        let rendered = format!("{:?}", CompactionOptions { physical: true }.to_crate());
        assert!(rendered.contains("physical: true"), "{rendered}");
        let default = format!("{:?}", CompactionOptions::default().to_crate());
        assert!(default.contains("physical: false"), "{default}");
    }
}
