//! Transactions: compares, operations, and their assembly into the crate
//! request.
//!
//! A compare or an operation validates at construction — a bad one can
//! never become valid later, so the error belongs where the value is
//! built. [`Txn::validate`] walks the whole tree again before sending:
//! the fields are public, so a hand-assembled tree can skip the
//! constructors, and the check before the send is what keeps a caller bug
//! from reaching etcd. Nesting is limited to [`MAX_TXN_DEPTH`]: etcd
//! applies deeper chains, but the client-side decoder stops reading the
//! answer far earlier, so beyond the limit a transaction would be applied
//! while the caller sees an error.

use etcd_client;

use crate::error::Error;
use crate::kv::{DeleteOptions, GetOptions, PutOptions};
use crate::range::validate_range;

/// How deeply transaction operations may nest: 32 levels of
/// [`TxnOp::txn`] below the top-level call.
///
/// etcd applies up to 127 levels and refuses the rest, while the protobuf
/// decoder of the client crate stops at roughly half of that; without the
/// limit a transaction could be applied and then fail to decode on the
/// way back, leaving the caller with an error and changed data.
pub const MAX_TXN_DEPTH: usize = 32;

/// The operation of a compare; the names match the etcd protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Equal,
    NotEqual,
    Greater,
    Less,
}

impl CompareOp {
    /// Parse the protocol name as the user passes it; an unknown name is
    /// a caller bug rejected before anything is built.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a name outside
    /// `EQUAL`/`NOT_EQUAL`/`GREATER`/`LESS`.
    pub fn parse(name: &str) -> Result<Self, Error> {
        match name {
            "EQUAL" => Ok(CompareOp::Equal),
            "NOT_EQUAL" => Ok(CompareOp::NotEqual),
            "GREATER" => Ok(CompareOp::Greater),
            "LESS" => Ok(CompareOp::Less),
            other => Err(Error::InvalidArgument(format!(
                "unknown compare operation {other:?}: \
                 expected EQUAL, NOT_EQUAL, GREATER or LESS"
            ))),
        }
    }

    fn to_crate(self) -> etcd_client::CompareOp {
        match self {
            CompareOp::Equal => etcd_client::CompareOp::Equal,
            CompareOp::NotEqual => etcd_client::CompareOp::NotEqual,
            CompareOp::Greater => etcd_client::CompareOp::Greater,
            CompareOp::Less => etcd_client::CompareOp::Less,
        }
    }
}

/// The key-value field a compare inspects, with the value it holds the
/// field against. One type per constructor keeps an impossible pairing —
/// a version compared with bytes — unrepresentable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompareSubject {
    /// The version of the key.
    Version(i64),
    /// The revision that created the key.
    CreateRevision(i64),
    /// The revision that last modified the key.
    ModRevision(i64),
    /// The stored value, compared byte by byte.
    Value(Vec<u8>),
    /// The lease the key is attached to.
    Lease(i64),
}

/// One comparison of a transaction: a key (or every key of a range)
/// against a value of one of its fields. Built by the constructors —
/// [`Compare::value`], [`Compare::version`], [`Compare::create_revision`],
/// [`Compare::mod_revision`], [`Compare::lease`] — which reject an empty
/// key before anything is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Compare {
    key: Vec<u8>,
    op: CompareOp,
    subject: CompareSubject,
    range_end: Option<Vec<u8>>,
}

/// The checks every compare passes at construction and again before the
/// send.
fn check_compare(compare: &Compare) -> Result<(), Error> {
    if compare.key.is_empty() {
        return Err(Error::InvalidArgument(
            "the compare key must not be empty".to_string(),
        ));
    }
    validate_range(&compare.key, compare.range_end.as_deref(), false)
}

/// A short rendering for messages and reprs: the key, the operation and
/// the target with its operand.
impl std::fmt::Display for Compare {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let op = match self.op {
            CompareOp::Equal => "EQUAL",
            CompareOp::NotEqual => "NOT_EQUAL",
            CompareOp::Greater => "GREATER",
            CompareOp::Less => "LESS",
        };
        let subject = match &self.subject {
            CompareSubject::Version(value) => format!("version, {value}"),
            CompareSubject::CreateRevision(value) => format!("create_revision, {value}"),
            CompareSubject::ModRevision(value) => format!("mod_revision, {value}"),
            CompareSubject::Value(value) => format!("value, {:?}", String::from_utf8_lossy(value)),
            CompareSubject::Lease(value) => format!("lease, {value}"),
        };
        write!(
            f,
            "{:?}, {op}, {subject}",
            String::from_utf8_lossy(&self.key)
        )?;
        if let Some(end) = &self.range_end {
            write!(f, ", range_end={:?}", String::from_utf8_lossy(end))?;
        }
        Ok(())
    }
}

impl Compare {
    fn new(key: impl Into<Vec<u8>>, op: CompareOp, subject: CompareSubject) -> Result<Self, Error> {
        let compare = Self {
            key: key.into(),
            op,
            subject,
            range_end: None,
        };
        check_compare(&compare)?;
        Ok(compare)
    }

    /// Compare the stored value of the key, byte by byte.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for an empty key.
    pub fn value(
        key: impl Into<Vec<u8>>,
        op: CompareOp,
        value: impl Into<Vec<u8>>,
    ) -> Result<Self, Error> {
        Self::new(key, op, CompareSubject::Value(value.into()))
    }

    /// Compare the version of the key.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for an empty key.
    pub fn version(key: impl Into<Vec<u8>>, op: CompareOp, version: i64) -> Result<Self, Error> {
        Self::new(key, op, CompareSubject::Version(version))
    }

    /// Compare the revision that created the key.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for an empty key.
    pub fn create_revision(
        key: impl Into<Vec<u8>>,
        op: CompareOp,
        revision: i64,
    ) -> Result<Self, Error> {
        Self::new(key, op, CompareSubject::CreateRevision(revision))
    }

    /// Compare the revision that last modified the key.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for an empty key.
    pub fn mod_revision(
        key: impl Into<Vec<u8>>,
        op: CompareOp,
        revision: i64,
    ) -> Result<Self, Error> {
        Self::new(key, op, CompareSubject::ModRevision(revision))
    }

    /// Compare the lease the key is attached to.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for an empty key.
    pub fn lease(key: impl Into<Vec<u8>>, op: CompareOp, lease: i64) -> Result<Self, Error> {
        Self::new(key, op, CompareSubject::Lease(lease))
    }

    /// Compare every key of `[key, range_end)` instead of the single key;
    /// the comparison holds only when it holds for each of them. The zero
    /// byte means all keys from the key, as with a ranged read.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a `range_end` that cannot select
    /// anything.
    pub fn with_range_end(mut self, range_end: impl Into<Vec<u8>>) -> Result<Self, Error> {
        let end = range_end.into();
        validate_range(&self.key, Some(&end), false)?;
        self.range_end = Some(end);
        Ok(self)
    }

    fn validate(&self) -> Result<(), Error> {
        check_compare(self)
    }

    /// The compare of the client crate; the key and the range travel with
    /// it.
    fn to_crate(&self) -> etcd_client::Compare {
        let mut compare = match &self.subject {
            CompareSubject::Version(value) => {
                etcd_client::Compare::version(self.key.clone(), self.op.to_crate(), *value)
            }
            CompareSubject::CreateRevision(value) => {
                etcd_client::Compare::create_revision(self.key.clone(), self.op.to_crate(), *value)
            }
            CompareSubject::ModRevision(value) => {
                etcd_client::Compare::mod_revision(self.key.clone(), self.op.to_crate(), *value)
            }
            CompareSubject::Value(value) => {
                etcd_client::Compare::value(self.key.clone(), self.op.to_crate(), value.clone())
            }
            CompareSubject::Lease(value) => {
                etcd_client::Compare::lease(self.key.clone(), self.op.to_crate(), *value)
            }
        };
        if let Some(end) = &self.range_end {
            compare = compare.with_range(end.clone());
        }
        compare
    }
}

/// One operation inside a transaction branch: the same shapes and options
/// as the top-level KV operations, or a nested transaction. The fields are
/// public because an enum cannot hide them — build through the
/// constructors, which check the key and the options, or make sure
/// [`Txn::validate`] runs before the tree is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxnOp {
    /// The same options as the top-level put.
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
        options: PutOptions,
    },
    /// A read that always answers with the full ranged-read response; the
    /// same options as the top-level `get_range`.
    Get { key: Vec<u8>, options: GetOptions },
    /// The same options as the top-level delete.
    Delete {
        key: Vec<u8>,
        options: DeleteOptions,
    },
    /// A nested transaction with its own comparisons and branches.
    Txn(Txn),
}

/// The checks every operation passes at construction and again before the
/// send.
fn check_op(op: &TxnOp) -> Result<(), Error> {
    match op {
        TxnOp::Put {
            key,
            value,
            options,
        } => {
            check_op_key(key)?;
            options.validate(value)
        }
        TxnOp::Get { key, options } => {
            check_op_key(key)?;
            options.validate(key)
        }
        TxnOp::Delete { key, options } => {
            check_op_key(key)?;
            options.validate(key)
        }
        TxnOp::Txn(txn) => txn.validate(),
    }
}

fn check_op_key(key: &[u8]) -> Result<(), Error> {
    if key.is_empty() {
        return Err(Error::InvalidArgument(
            "the transaction operation key must not be empty".to_string(),
        ));
    }
    Ok(())
}

impl TxnOp {
    /// A put operation with the options of the top-level put.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for an empty key or unusable options.
    pub fn put(
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
        options: PutOptions,
    ) -> Result<Self, Error> {
        let op = TxnOp::Put {
            key: key.into(),
            value: value.into(),
            options,
        };
        check_op(&op)?;
        Ok(op)
    }

    /// A read operation with the options of the top-level ranged read; it
    /// always answers with the full response, `kvs` included.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for an empty key or unusable options.
    pub fn get(key: impl Into<Vec<u8>>, options: GetOptions) -> Result<Self, Error> {
        let op = TxnOp::Get {
            key: key.into(),
            options,
        };
        check_op(&op)?;
        Ok(op)
    }

    /// A delete operation with the options of the top-level delete.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for an empty key or unusable options.
    pub fn delete(key: impl Into<Vec<u8>>, options: DeleteOptions) -> Result<Self, Error> {
        let op = TxnOp::Delete {
            key: key.into(),
            options,
        };
        check_op(&op)?;
        Ok(op)
    }

    /// A nested transaction with its own comparisons and branches.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] when the transaction would nest deeper
    /// than [`MAX_TXN_DEPTH`].
    pub fn txn(txn: Txn) -> Result<Self, Error> {
        check_depth(1 + txn.nesting_depth())?;
        Ok(TxnOp::Txn(txn))
    }

    fn to_crate(&self) -> etcd_client::TxnOp {
        match self {
            TxnOp::Put {
                key,
                value,
                options,
            } => etcd_client::TxnOp::put(key.clone(), value.clone(), Some(options.to_crate())),
            TxnOp::Get { key, options } => {
                etcd_client::TxnOp::get(key.clone(), Some(options.to_crate()))
            }
            TxnOp::Delete { key, options } => {
                etcd_client::TxnOp::delete(key.clone(), Some(options.to_crate()))
            }
            TxnOp::Txn(txn) => etcd_client::TxnOp::txn(txn.to_crate()),
        }
    }
}

/// The nesting check: a transaction may contain at most `MAX_TXN_DEPTH`
/// levels of nested transactions below itself.
fn check_depth(nesting: usize) -> Result<(), Error> {
    if nesting > MAX_TXN_DEPTH {
        return Err(Error::InvalidArgument(format!(
            "transactions may nest at most {MAX_TXN_DEPTH} levels deep"
        )));
    }
    Ok(())
}

/// A transaction: comparisons and the two operation branches, exactly as
/// the etcd protocol takes them. The fields are public so a transaction
/// can be assembled from pieces; [`Txn::validate`] checks a whole tree
/// before it is sent.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Txn {
    /// All comparisons must hold for the `success` branch to run.
    pub compare: Vec<Compare>,
    /// Applied atomically when every comparison holds — or always, when
    /// there are none.
    pub success: Vec<TxnOp>,
    /// Applied atomically when any comparison fails.
    pub failure: Vec<TxnOp>,
}

impl Txn {
    /// The deepest chain of nested transactions inside, not counting this
    /// one.
    pub fn nesting_depth(&self) -> usize {
        self.success
            .iter()
            .chain(&self.failure)
            .map(|op| match op {
                TxnOp::Txn(txn) => 1 + txn.nesting_depth(),
                _ => 0,
            })
            .max()
            .unwrap_or(0)
    }

    /// Check every compare and operation of the tree, and the nesting
    /// depth, before anything is sent. Runs even on a tree assembled
    /// without the constructors.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for an empty key, an unusable range or
    /// options anywhere in the tree, or nesting beyond [`MAX_TXN_DEPTH`].
    pub fn validate(&self) -> Result<(), Error> {
        check_depth(self.nesting_depth())?;
        for compare in &self.compare {
            compare.validate()?;
        }
        for op in self.success.iter().chain(&self.failure) {
            check_op(op)?;
        }
        Ok(())
    }

    /// The transaction of the client crate, assembled by calling `when`,
    /// `and_then` and `or_else` exactly once each and in that order — the
    /// crate refuses any other shape.
    pub fn to_crate(&self) -> etcd_client::Txn {
        let mut txn = etcd_client::Txn::new();
        if !self.compare.is_empty() {
            txn = txn.when(
                self.compare
                    .iter()
                    .map(Compare::to_crate)
                    .collect::<Vec<_>>(),
            );
        }
        if !self.success.is_empty() {
            txn = txn.and_then(self.success.iter().map(TxnOp::to_crate).collect::<Vec<_>>());
        }
        if !self.failure.is_empty() {
            txn = txn.or_else(self.failure.iter().map(TxnOp::to_crate).collect::<Vec<_>>());
        }
        txn
    }
}

#[cfg(test)]
mod tests {
    use super::{Compare, CompareOp, MAX_TXN_DEPTH, Txn, TxnOp};
    use crate::error::Error;
    use crate::kv::{DeleteOptions, GetOptions, PutOptions, SortOrder, SortTarget};
    use etcd_client::proto::{PbTargetUnion, PbTxnOpRequest, PbTxnRequest};
    use etcd_client::{CompareOp as CrateCompareOp, proto::PbCompareTarget};

    fn kind(result: Result<(), Error>) -> &'static str {
        match result {
            Ok(()) => "ok",
            Err(Error::InvalidArgument(_)) => "invalid_argument",
            Err(err) => panic!("unexpected error: {err:?}"),
        }
    }

    fn value_cmp(key: &[u8], op: CompareOp, value: &[u8]) -> Compare {
        Compare::value(key, op, value).expect("a plain value compare")
    }

    fn puts(key: &[u8], value: &[u8]) -> TxnOp {
        TxnOp::put(key, value, PutOptions::default()).expect("a plain put operation")
    }

    fn nested(nesting: usize) -> Txn {
        let mut txn = Txn {
            success: vec![puts(b"deep/key", b"v")],
            ..Txn::default()
        };
        for _ in 0..nesting {
            txn = Txn {
                // A false compare sends the execution into the failure
                // branch that holds the next level.
                compare: vec![value_cmp(b"deep/key", CompareOp::Equal, b"never")],
                failure: vec![TxnOp::txn(txn).expect("within the nesting limit")],
                ..Txn::default()
            };
        }
        txn
    }

    #[test]
    fn compare_operations_parse_and_reject_the_unknown() {
        assert_eq!(CompareOp::parse("EQUAL").unwrap(), CompareOp::Equal);
        assert_eq!(CompareOp::parse("NOT_EQUAL").unwrap(), CompareOp::NotEqual);
        assert_eq!(CompareOp::parse("GREATER").unwrap(), CompareOp::Greater);
        assert_eq!(CompareOp::parse("LESS").unwrap(), CompareOp::Less);
        assert!(matches!(
            CompareOp::parse("equal"),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            CompareOp::parse(""),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn compares_reject_an_empty_key_at_construction() {
        for built in [
            Compare::value(b"", CompareOp::Equal, b"v").map(|_| ()),
            Compare::version(b"", CompareOp::Equal, 1).map(|_| ()),
            Compare::create_revision(b"", CompareOp::Equal, 1).map(|_| ()),
            Compare::mod_revision(b"", CompareOp::Equal, 1).map(|_| ()),
            Compare::lease(b"", CompareOp::Equal, 1).map(|_| ()),
        ] {
            assert_eq!(kind(built), "invalid_argument");
        }
    }

    #[test]
    fn compare_ranges_validate_like_reads() {
        let compare = value_cmp(b"key", CompareOp::Equal, b"v");
        assert_eq!(
            kind(compare.clone().with_range_end(b"kez").map(|_| ())),
            "ok"
        );
        assert_eq!(
            kind(compare.clone().with_range_end(b"\x00").map(|_| ())),
            "ok"
        );
        assert_eq!(
            kind(compare.clone().with_range_end(b"key").map(|_| ())),
            "invalid_argument"
        );
        assert_eq!(
            kind(compare.with_range_end(b"k").map(|_| ())),
            "invalid_argument"
        );
    }

    #[test]
    fn value_and_range_compares_reach_the_request() {
        let txn = Txn {
            compare: vec![
                value_cmp(b"key", CompareOp::Equal, b"stored"),
                value_cmp(b"from", CompareOp::Greater, b"1")
                    .with_range_end(b"til")
                    .expect("a usable range"),
            ],
            ..Txn::default()
        };
        let pb = PbTxnRequest::from(txn.to_crate());
        assert_eq!(pb.compare.len(), 2);

        let plain = &pb.compare[0];
        assert_eq!(plain.key, b"key".to_vec());
        assert_eq!(plain.result, CrateCompareOp::Equal as i32);
        assert_eq!(plain.target, PbCompareTarget::Value as i32);
        assert_eq!(plain.range_end, Vec::<u8>::new());
        match &plain.target_union {
            Some(PbTargetUnion::Value(value)) => assert_eq!(value, b"stored"),
            other => panic!("expected the value union, got {other:?}"),
        }

        let ranged = &pb.compare[1];
        assert_eq!(ranged.key, b"from".to_vec());
        assert_eq!(ranged.result, CrateCompareOp::Greater as i32);
        assert_eq!(ranged.range_end, b"til".to_vec());
    }

    #[test]
    fn numeric_compares_reach_the_request_with_their_target() {
        let txn = Txn {
            compare: vec![
                Compare::version(b"k", CompareOp::NotEqual, 3).expect("a usable version"),
                Compare::create_revision(b"k", CompareOp::Less, 41).expect("a usable creation"),
                Compare::mod_revision(b"k", CompareOp::Greater, 42).expect("a usable mod"),
                Compare::lease(b"k", CompareOp::Equal, 77).expect("a usable lease"),
            ],
            ..Txn::default()
        };
        let pb = PbTxnRequest::from(txn.to_crate());
        let expected = [
            (PbCompareTarget::Version as i32, PbTargetUnion::Version(3)),
            (
                PbCompareTarget::Create as i32,
                PbTargetUnion::CreateRevision(41),
            ),
            (PbCompareTarget::Mod as i32, PbTargetUnion::ModRevision(42)),
            (PbCompareTarget::Lease as i32, PbTargetUnion::Lease(77)),
        ];
        for (compare, (target, union)) in pb.compare.iter().zip(expected) {
            assert_eq!(compare.target, target);
            match (&compare.target_union, &union) {
                (Some(left), right) => assert_eq!(left, right, "union for target {target}"),
                (None, _) => panic!("the compare carries no operand"),
            }
        }
    }

    #[test]
    fn operations_reject_bad_arguments_at_construction() {
        assert_eq!(
            kind(TxnOp::put(b"", b"v", PutOptions::default()).map(|_| ())),
            "invalid_argument"
        );
        assert_eq!(
            kind(
                TxnOp::put(
                    b"k",
                    b"v",
                    PutOptions {
                        ignore_value: true,
                        ..PutOptions::default()
                    }
                )
                .map(|_| ())
            ),
            "invalid_argument"
        );
        assert_eq!(
            kind(TxnOp::get(b"", GetOptions::default()).map(|_| ())),
            "invalid_argument"
        );
        assert_eq!(
            kind(
                TxnOp::get(
                    b"k",
                    GetOptions {
                        prefix: true,
                        range_end: Some(b"kez".to_vec()),
                        ..GetOptions::default()
                    }
                )
                .map(|_| ())
            ),
            "invalid_argument"
        );
        assert_eq!(
            kind(
                TxnOp::delete(
                    b"k",
                    DeleteOptions {
                        range_end: Some(b"k".to_vec()),
                        ..DeleteOptions::default()
                    }
                )
                .map(|_| ())
            ),
            "invalid_argument"
        );
    }

    #[test]
    fn operations_map_with_their_options_and_nesting() {
        let inner = Txn {
            success: vec![
                puts(b"inner/put", b"v"),
                TxnOp::get(
                    b"inner/get",
                    GetOptions {
                        limit: Some(2),
                        sort_order: SortOrder::Descend,
                        sort_target: SortTarget::Mod,
                        ..GetOptions::default()
                    },
                )
                .expect("a usable read"),
            ],
            ..Txn::default()
        };
        let txn = Txn {
            success: vec![
                TxnOp::put(
                    b"outer",
                    b"v",
                    PutOptions {
                        lease: 77,
                        prev_kv: true,
                        ..PutOptions::default()
                    },
                )
                .expect("a usable put"),
                TxnOp::get(b"outer", GetOptions::default()).expect("a usable read"),
                TxnOp::delete(
                    b"outer",
                    DeleteOptions {
                        prev_kv: true,
                        ..DeleteOptions::default()
                    },
                )
                .expect("a usable delete"),
                TxnOp::txn(inner).expect("within the nesting limit"),
            ],
            ..Txn::default()
        };
        let pb = PbTxnRequest::from(txn.to_crate());
        assert!(pb.compare.is_empty());
        assert_eq!(pb.success.len(), 4);

        let rendered = format!("{:?}", pb.success[0]);
        assert!(rendered.contains("lease: 77"), "{rendered}");
        assert!(rendered.contains("prev_kv: true"), "{rendered}");
        assert!(
            matches!(
                &pb.success[1].request,
                Some(PbTxnOpRequest::RequestRange(_))
            ),
            "{:?}",
            pb.success[1]
        );
        assert!(
            matches!(
                &pb.success[2].request,
                Some(PbTxnOpRequest::RequestDeleteRange(_))
            ),
            "{:?}",
            pb.success[2]
        );

        let nested = format!("{:?}", pb.success[3]);
        assert!(nested.contains("RequestTxn"), "{nested}");
        assert!(nested.contains("lease: 0"), "{nested}"); // the inner put
        assert!(nested.contains("limit: 2"), "{nested}"); // the inner read
        assert!(nested.contains("sort_order: Descend"), "{nested}");
    }

    #[test]
    fn branches_land_in_their_own_lists() {
        let txn = Txn {
            compare: vec![value_cmp(b"k", CompareOp::Equal, b"v")],
            success: vec![puts(b"when/true", b"v")],
            failure: vec![puts(b"when/false", b"v")],
        };
        let pb = PbTxnRequest::from(txn.to_crate());
        assert_eq!(pb.compare.len(), 1);
        assert_eq!(pb.success.len(), 1);
        assert_eq!(pb.failure.len(), 1);
        let success = format!("{:?}", pb.success[0].request);
        let failure = format!("{:?}", pb.failure[0].request);
        // Branches hold different keys; both are plain puts.
        assert!(success.contains("RequestPut"), "{success}");
        assert!(failure.contains("RequestPut"), "{failure}");
        assert_ne!(success, failure);
    }

    #[test]
    fn empty_lists_skip_their_builder_call() {
        let pb = PbTxnRequest::from(Txn::default().to_crate());
        assert!(pb.compare.is_empty());
        assert!(pb.success.is_empty());
        assert!(pb.failure.is_empty());
    }

    #[test]
    fn nesting_of_32_passes_and_33_is_refused_at_construction() {
        assert_eq!(kind(nested(MAX_TXN_DEPTH).validate().map(|_| ())), "ok");
        let too_deep = nested(MAX_TXN_DEPTH);
        assert_eq!(kind(TxnOp::txn(too_deep).map(|_| ())), "invalid_argument");
    }

    #[test]
    fn validate_catches_a_tree_built_without_constructors() {
        // An operation with an empty key, hand-built over the public enum.
        let txn = Txn {
            success: vec![TxnOp::Put {
                key: Vec::new(),
                value: b"v".to_vec(),
                options: PutOptions::default(),
            }],
            ..Txn::default()
        };
        assert_eq!(kind(txn.validate().map(|_| ())), "invalid_argument");

        // A nested transaction past the limit, hand-built over the enum.
        let mut deep = nested(MAX_TXN_DEPTH);
        for _ in 0..MAX_TXN_DEPTH {
            deep = Txn {
                failure: vec![TxnOp::Txn(std::mem::take(&mut deep))],
                ..Txn::default()
            };
        }
        assert_eq!(kind(deep.validate().map(|_| ())), "invalid_argument");
    }

    #[test]
    fn nesting_depth_counts_only_nested_levels() {
        assert_eq!(Txn::default().nesting_depth(), 0);
        assert_eq!(
            Txn {
                success: vec![puts(b"k", b"v")],
                ..Txn::default()
            }
            .nesting_depth(),
            0
        );
        assert_eq!(nested(3).nesting_depth(), 3);
    }
}
