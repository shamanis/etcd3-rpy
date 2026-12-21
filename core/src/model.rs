//! The data model shown to Python, and its conversion from `etcd-client`.
//!
//! The model mirrors the gRPC shapes without additions: it stays valid no
//! matter what conveniences the later sub-API changes add. Conversions take
//! references — the crate hands out borrowed views into its responses.

use etcd_client;

/// One key-value pair as stored by etcd.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KeyValue {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub create_revision: i64,
    pub mod_revision: i64,
    pub version: i64,
    pub lease: i64,
}

impl From<&etcd_client::KeyValue> for KeyValue {
    fn from(kv: &etcd_client::KeyValue) -> Self {
        Self {
            key: kv.key().to_vec(),
            value: kv.value().to_vec(),
            create_revision: kv.create_revision(),
            mod_revision: kv.mod_revision(),
            version: kv.version(),
            lease: kv.lease(),
        }
    }
}

/// The general header etcd attaches to responses. All-zero when etcd sends
/// none (a call that did not touch the key-value store).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResponseHeader {
    pub cluster_id: u64,
    pub member_id: u64,
    pub revision: i64,
    pub raft_term: u64,
}

impl From<&etcd_client::ResponseHeader> for ResponseHeader {
    fn from(header: &etcd_client::ResponseHeader) -> Self {
        Self {
            cluster_id: header.cluster_id(),
            member_id: header.member_id(),
            revision: header.revision(),
            raft_term: header.raft_term(),
        }
    }
}

/// The response to a put: the header, and the pair as it was before the
/// put when the request asked for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutResponse {
    pub header: ResponseHeader,
    pub prev_kv: Option<KeyValue>,
}

impl From<etcd_client::PutResponse> for PutResponse {
    fn from(resp: etcd_client::PutResponse) -> Self {
        Self {
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
            prev_kv: resp.prev_key().map(KeyValue::from),
        }
    }
}

/// The response to a ranged read: the pairs matched, the number of keys in
/// the range (independent of the limit and the revision filters), and
/// whether keys remain beyond the limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetResponse {
    pub header: ResponseHeader,
    pub kvs: Vec<KeyValue>,
    pub count: i64,
    pub more: bool,
}

impl From<etcd_client::GetResponse> for GetResponse {
    fn from(resp: etcd_client::GetResponse) -> Self {
        Self {
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
            kvs: resp.kvs().iter().map(KeyValue::from).collect(),
            count: resp.count(),
            more: resp.more(),
        }
    }
}

/// The response to a delete: how many keys went away, and the removed
/// pairs when the request asked for them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteResponse {
    pub header: ResponseHeader,
    pub deleted: i64,
    pub prev_kvs: Vec<KeyValue>,
}

impl From<etcd_client::DeleteResponse> for DeleteResponse {
    fn from(resp: etcd_client::DeleteResponse) -> Self {
        Self {
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
            deleted: resp.deleted(),
            prev_kvs: resp.prev_kvs().iter().map(KeyValue::from).collect(),
        }
    }
}

/// The response to a compaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionResponse {
    pub header: ResponseHeader,
}

impl From<etcd_client::CompactionResponse> for CompactionResponse {
    fn from(resp: etcd_client::CompactionResponse) -> Self {
        Self {
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
        }
    }
}

/// The response to one operation of an executed transaction branch: the
/// same shape the operation returns at the top level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxnOpResponse {
    Put(PutResponse),
    Get(GetResponse),
    Delete(DeleteResponse),
    /// A nested transaction's own response. Its header stays zeroed —
    /// etcd attaches headers only to the top-level transaction.
    Txn(TxnResponse),
}

impl From<etcd_client::TxnOpResponse> for TxnOpResponse {
    fn from(op: etcd_client::TxnOpResponse) -> Self {
        match op {
            etcd_client::TxnOpResponse::Put(put) => TxnOpResponse::Put(PutResponse::from(put)),
            etcd_client::TxnOpResponse::Get(get) => TxnOpResponse::Get(GetResponse::from(get)),
            etcd_client::TxnOpResponse::Delete(delete) => {
                TxnOpResponse::Delete(DeleteResponse::from(delete))
            }
            etcd_client::TxnOpResponse::Txn(txn) => TxnOpResponse::Txn(TxnResponse::from(txn)),
        }
    }
}

/// The response to a transaction: whether the comparisons held, and the
/// answers of the executed branch in its order. A false `succeeded` means
/// the `failure` branch ran — the transaction still succeeded as a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnResponse {
    pub header: ResponseHeader,
    pub succeeded: bool,
    pub responses: Vec<TxnOpResponse>,
}

impl From<etcd_client::TxnResponse> for TxnResponse {
    fn from(resp: etcd_client::TxnResponse) -> Self {
        Self {
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
            succeeded: resp.succeeded(),
            responses: resp
                .op_responses()
                .into_iter()
                .map(TxnOpResponse::from)
                .collect(),
        }
    }
}

/// The response to a lease grant: the identifier to attach keys with, and
/// the TTL etcd chose — never below its configured minimum, so it may
/// exceed the requested one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseGrantResponse {
    pub id: i64,
    pub ttl: i64,
    pub header: ResponseHeader,
}

impl From<etcd_client::LeaseGrantResponse> for LeaseGrantResponse {
    fn from(resp: etcd_client::LeaseGrantResponse) -> Self {
        Self {
            id: resp.id(),
            ttl: resp.ttl(),
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
        }
    }
}

/// The response to a lease revoke: the attached keys are already deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseRevokeResponse {
    pub header: ResponseHeader,
}

impl From<etcd_client::LeaseRevokeResponse> for LeaseRevokeResponse {
    fn from(resp: etcd_client::LeaseRevokeResponse) -> Self {
        Self {
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
        }
    }
}

/// The state of a lease: the remaining TTL in seconds, the TTL it was
/// granted with, and — when the caller asked — the keys attached to it.
/// A remaining TTL of `-1` (the lease is gone) the client turns into
/// `None`; the model passes it through.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseTimeToLiveResponse {
    pub id: i64,
    pub ttl: i64,
    pub granted_ttl: i64,
    pub keys: Vec<Vec<u8>>,
    pub header: ResponseHeader,
}

impl From<etcd_client::LeaseTimeToLiveResponse> for LeaseTimeToLiveResponse {
    fn from(resp: etcd_client::LeaseTimeToLiveResponse) -> Self {
        Self {
            id: resp.id(),
            ttl: resp.ttl(),
            granted_ttl: resp.granted_ttl(),
            keys: resp.keys().to_vec(),
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
        }
    }
}

/// One answer of the keep-alive exchange: the lease was renewed, the
/// remaining TTL is back at the granted value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseKeepAliveResponse {
    pub id: i64,
    pub ttl: i64,
    pub header: ResponseHeader,
}

impl From<etcd_client::LeaseKeepAliveResponse> for LeaseKeepAliveResponse {
    fn from(resp: etcd_client::LeaseKeepAliveResponse) -> Self {
        Self {
            id: resp.id(),
            ttl: resp.ttl(),
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
        }
    }
}

/// The kind of a watch event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventType {
    Put,
    Delete,
}

impl EventType {
    /// The name shown to Python, matching the etcd event type names.
    pub const fn name(self) -> &'static str {
        match self {
            EventType::Put => "PUT",
            EventType::Delete => "DELETE",
        }
    }
}

impl From<etcd_client::EventType> for EventType {
    fn from(event_type: etcd_client::EventType) -> Self {
        match event_type {
            etcd_client::EventType::Put => EventType::Put,
            etcd_client::EventType::Delete => EventType::Delete,
        }
    }
}

/// One watch event. `kv` carries the current pair for a put and the deleted
/// key for a delete; `prev_kv` is only present when the watch was started
/// with the previous pair requested.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Event {
    pub event_type: EventType,
    pub kv: Option<KeyValue>,
    pub prev_kv: Option<KeyValue>,
}

impl From<&etcd_client::Event> for Event {
    fn from(event: &etcd_client::Event) -> Self {
        Self {
            event_type: EventType::from(event.event_type()),
            kv: event.kv().map(KeyValue::from),
            prev_kv: event.prev_kv().map(KeyValue::from),
        }
    }
}

/// The response of an Auth management operation that carries nothing but
/// the header: enabling and disabling authentication, user and role
/// creation and deletion, password changes, role grants and revocations,
/// permission grants and revocations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthResponse {
    pub header: ResponseHeader,
}

macro_rules! auth_header_response {
    ($crate_type:ty, $model_type:ident) => {
        impl From<$crate_type> for $model_type {
            fn from(resp: $crate_type) -> Self {
                Self {
                    header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
                }
            }
        }
    };
}

auth_header_response!(etcd_client::AuthEnableResponse, AuthResponse);
auth_header_response!(etcd_client::AuthDisableResponse, AuthResponse);
auth_header_response!(etcd_client::UserAddResponse, AuthResponse);
auth_header_response!(etcd_client::UserDeleteResponse, AuthResponse);
auth_header_response!(etcd_client::UserChangePasswordResponse, AuthResponse);
auth_header_response!(etcd_client::UserGrantRoleResponse, AuthResponse);
auth_header_response!(etcd_client::UserRevokeRoleResponse, AuthResponse);
auth_header_response!(etcd_client::RoleAddResponse, AuthResponse);
auth_header_response!(etcd_client::RoleDeleteResponse, AuthResponse);
auth_header_response!(etcd_client::RoleGrantPermissionResponse, AuthResponse);
auth_header_response!(etcd_client::RoleRevokePermissionResponse, AuthResponse);

/// The roles of a user, as `user_get` returns them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserGetResponse {
    pub roles: Vec<String>,
    pub header: ResponseHeader,
}

impl From<etcd_client::UserGetResponse> for UserGetResponse {
    fn from(resp: etcd_client::UserGetResponse) -> Self {
        Self {
            roles: resp.roles().to_vec(),
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
        }
    }
}

/// One stored permission of a role: exactly what etcd keeps — the type,
/// the key and the range end (`""` for a single key, the computed prefix
/// end for a prefix, `"\\0"` for "from the key").
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Permission {
    /// The upper-case proto name (`"READ"`, `"WRITE"`, `"READWRITE"`), or
    /// the decimal number for a type etcd stored but the protocol does
    /// not define — a third-party client may write one.
    pub perm_type: String,
    pub key: Vec<u8>,
    pub range_end: Vec<u8>,
}

impl From<&etcd_client::Permission> for Permission {
    fn from(perm: &etcd_client::Permission) -> Self {
        Self {
            perm_type: perm_type_name(perm.get_type()),
            key: perm.key().to_vec(),
            range_end: perm.range_end().to_vec(),
        }
    }
}

/// The name of a `PermissionType` value by its proto number: 0, 1 and 2
/// are the defined READ, WRITE and READWRITE; anything else a third-party
/// client wrote comes back as its decimal string.
pub(crate) fn perm_type_name(perm_type: i32) -> String {
    match perm_type {
        0 => "READ".to_string(),
        1 => "WRITE".to_string(),
        2 => "READWRITE".to_string(),
        other => other.to_string(),
    }
}

/// The permissions of a role, as `role_get` returns them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleGetResponse {
    pub permissions: Vec<Permission>,
    pub header: ResponseHeader,
}

impl From<etcd_client::RoleGetResponse> for RoleGetResponse {
    fn from(resp: etcd_client::RoleGetResponse) -> Self {
        Self {
            permissions: resp.permissions().iter().map(Permission::from).collect(),
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
        }
    }
}

/// One member of the etcd cluster. A member registered but not started
/// yet carries an empty name and no client URLs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub id: u64,
    pub name: String,
    pub peer_urls: Vec<String>,
    pub client_urls: Vec<String>,
    pub is_learner: bool,
}

impl From<&etcd_client::Member> for Member {
    fn from(member: &etcd_client::Member) -> Self {
        Self {
            id: member.id(),
            name: member.name().to_string(),
            peer_urls: member.peer_urls().to_vec(),
            client_urls: member.client_urls().to_vec(),
            is_learner: member.is_learner(),
        }
    }
}

/// The status of the member that answered: its version of etcd, the sizes
/// of its database, the leader it sees and the alarms it reports. The
/// `errors` carry etcd's own texts, one per active alarm, trailing space
/// included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub header: ResponseHeader,
    pub version: String,
    pub db_size: i64,
    pub db_size_in_use: i64,
    pub leader: u64,
    pub raft_index: u64,
    pub raft_applied_index: u64,
    pub raft_term: u64,
    pub errors: Vec<String>,
    pub is_learner: bool,
}

impl From<etcd_client::StatusResponse> for Status {
    fn from(resp: etcd_client::StatusResponse) -> Self {
        Self {
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
            version: resp.version().to_string(),
            db_size: resp.db_size(),
            db_size_in_use: resp.raft_used_db_size(),
            leader: resp.leader(),
            raft_index: resp.raft_index(),
            raft_applied_index: resp.raft_applied_index(),
            raft_term: resp.raft_term(),
            errors: resp.errors().to_vec(),
            is_learner: resp.is_learner(),
        }
    }
}

/// The hash of all keys up to a revision, as `hash_kv` returns it. Two
/// members agree when both the `hash` and the `compact_revision` agree:
/// a compaction changes the hash of the same revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashKVResponse {
    pub header: ResponseHeader,
    pub hash: u32,
    pub compact_revision: i64,
}

impl From<etcd_client::HashKvResponse> for HashKVResponse {
    fn from(resp: etcd_client::HashKvResponse) -> Self {
        Self {
            header: resp.header().map(ResponseHeader::from).unwrap_or_default(),
            hash: resp.hash(),
            compact_revision: resp.compact_version(),
        }
    }
}

/// An alarm of the cluster: the member it was raised on and the type, as
/// the protocol names it — `NOSPACE`, `CORRUPT`, or the decimal string of
/// a type this version of the library does not know.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alarm {
    pub member_id: u64,
    pub alarm: String,
}

/// The name of an alarm type, for the model and its Python view: known
/// types by name, anything else by its protocol number.
pub fn alarm_type_name(alarm_type: etcd_client::AlarmType) -> String {
    match alarm_type {
        etcd_client::AlarmType::Nospace => "NOSPACE".to_string(),
        etcd_client::AlarmType::Corrupt => "CORRUPT".to_string(),
        other => (other as i32).to_string(),
    }
}

impl From<&etcd_client::AlarmMember> for Alarm {
    fn from(alarm: &etcd_client::AlarmMember) -> Self {
        Self {
            member_id: alarm.member_id(),
            alarm: alarm_type_name(alarm.alarm()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CompactionResponse, DeleteResponse, Event, EventType, GetResponse, KeyValue,
        LeaseGrantResponse, LeaseKeepAliveResponse, LeaseRevokeResponse, LeaseTimeToLiveResponse,
        PutResponse, ResponseHeader, TxnOpResponse, TxnResponse,
    };
    use etcd_client::proto::{
        PbCompactionResponse, PbDeleteResponse, PbEvent, PbKeyValue, PbLeaseGrantResponse,
        PbLeaseKeepAliveResponse, PbLeaseRevokeResponse, PbLeaseTimeToLiveResponse, PbPutResponse,
        PbRangeResponse, PbResponseHeader, PbResponseOp, PbTxnOpResponse, PbTxnResponse,
    };

    fn pb_kv(key: &[u8], value: &[u8]) -> PbKeyValue {
        PbKeyValue {
            key: key.to_vec(),
            value: value.to_vec(),
            create_revision: 10,
            mod_revision: 12,
            version: 3,
            lease: 77,
        }
    }

    #[test]
    fn key_value_copies_every_field() {
        let pb = pb_kv(b"some/key", b"some/value");
        let kv = KeyValue::from(&etcd_client::KeyValue(pb));
        assert_eq!(kv.key, b"some/key".to_vec());
        assert_eq!(kv.value, b"some/value".to_vec());
        assert_eq!(kv.create_revision, 10);
        assert_eq!(kv.mod_revision, 12);
        assert_eq!(kv.version, 3);
        assert_eq!(kv.lease, 77);
    }

    #[test]
    fn header_takes_the_fields_when_present() {
        let pb_header = PbResponseHeader {
            cluster_id: 1,
            member_id: 2,
            revision: 3,
            raft_term: 4,
        };
        let resp = etcd_client::PutResponse(PbPutResponse {
            header: Some(pb_header),
            ..Default::default()
        });
        let put = PutResponse::from(resp);
        assert_eq!(
            put.header,
            ResponseHeader {
                cluster_id: 1,
                member_id: 2,
                revision: 3,
                raft_term: 4,
            }
        );
    }

    #[test]
    fn header_defaults_to_zero_when_absent() {
        let resp = etcd_client::PutResponse(PbPutResponse::default());
        let put = PutResponse::from(resp);
        assert_eq!(put.header, ResponseHeader::default());
        assert!(put.prev_kv.is_none());
    }

    #[test]
    fn put_response_carries_the_previous_pair_when_present() {
        let resp = etcd_client::PutResponse(PbPutResponse {
            header: Some(PbResponseHeader {
                revision: 9,
                ..Default::default()
            }),
            prev_kv: Some(pb_kv(b"k", b"old")),
        });
        let put = PutResponse::from(resp);
        assert_eq!(put.header.revision, 9);
        assert_eq!(put.prev_kv.unwrap().value, b"old".to_vec());
    }

    #[test]
    fn get_response_carries_pairs_count_and_more() {
        let resp = GetResponse::from(etcd_client::GetResponse(PbRangeResponse {
            header: Some(PbResponseHeader {
                revision: 9,
                ..Default::default()
            }),
            kvs: vec![pb_kv(b"k1", b"v1"), pb_kv(b"k2", b"v2")],
            more: true,
            count: 4,
        }));
        assert_eq!(resp.header.revision, 9);
        assert_eq!(resp.kvs.len(), 2);
        assert_eq!(resp.kvs[0].key, b"k1".to_vec());
        assert_eq!(resp.kvs[1].key, b"k2".to_vec());
        assert_eq!(resp.count, 4);
        assert!(resp.more);
    }

    #[test]
    fn empty_get_response_defaults_to_no_pairs() {
        let resp = GetResponse::from(etcd_client::GetResponse(PbRangeResponse::default()));
        assert_eq!(resp.header, ResponseHeader::default());
        assert!(resp.kvs.is_empty());
        assert_eq!(resp.count, 0);
        assert!(!resp.more);
    }

    #[test]
    fn delete_response_carries_the_count_and_previous_pairs() {
        let resp = DeleteResponse::from(etcd_client::DeleteResponse(PbDeleteResponse {
            header: Some(PbResponseHeader {
                revision: 9,
                ..Default::default()
            }),
            deleted: 2,
            prev_kvs: vec![pb_kv(b"k1", b"v1"), pb_kv(b"k2", b"v2")],
        }));
        assert_eq!(resp.deleted, 2);
        assert_eq!(resp.prev_kvs.len(), 2);
        assert_eq!(resp.prev_kvs[1].value, b"v2".to_vec());
    }

    #[test]
    fn delete_of_a_missing_key_reports_nothing_deleted() {
        let resp = DeleteResponse::from(etcd_client::DeleteResponse(PbDeleteResponse::default()));
        assert_eq!(resp.deleted, 0);
        assert!(resp.prev_kvs.is_empty());
    }

    #[test]
    fn compaction_response_carries_the_header_only() {
        let resp =
            CompactionResponse::from(etcd_client::CompactionResponse(PbCompactionResponse {
                header: Some(PbResponseHeader {
                    revision: 16,
                    ..Default::default()
                }),
            }));
        assert_eq!(resp.header.revision, 16);
    }

    #[test]
    fn txn_response_carries_succeeded_and_every_operation_kind() {
        let pb = etcd_client::TxnResponse(PbTxnResponse {
            header: Some(PbResponseHeader {
                revision: 9,
                ..Default::default()
            }),
            succeeded: true,
            responses: vec![
                PbResponseOp {
                    response: Some(PbTxnOpResponse::ResponsePut(PbPutResponse {
                        header: Some(PbResponseHeader {
                            revision: 9,
                            ..Default::default()
                        }),
                        prev_kv: Some(pb_kv(b"k", b"old")),
                    })),
                },
                PbResponseOp {
                    response: Some(PbTxnOpResponse::ResponseRange(PbRangeResponse {
                        kvs: vec![pb_kv(b"k1", b"v1")],
                        count: 1,
                        ..Default::default()
                    })),
                },
                PbResponseOp {
                    response: Some(PbTxnOpResponse::ResponseDeleteRange(PbDeleteResponse {
                        deleted: 1,
                        ..Default::default()
                    })),
                },
                PbResponseOp {
                    response: Some(PbTxnOpResponse::ResponseTxn(PbTxnResponse {
                        succeeded: false,
                        ..Default::default()
                    })),
                },
            ],
        });
        let txn = TxnResponse::from(pb);
        assert_eq!(txn.header.revision, 9);
        assert!(txn.succeeded);
        assert_eq!(txn.responses.len(), 4);

        let TxnOpResponse::Put(put) = &txn.responses[0] else {
            panic!("expected a put response, got {:?}", txn.responses[0]);
        };
        assert_eq!(
            put.prev_kv
                .as_ref()
                .expect("the asked-for previous pair")
                .value,
            b"old".to_vec()
        );
        let TxnOpResponse::Get(get) = &txn.responses[1] else {
            panic!("expected a get response, got {:?}", txn.responses[1]);
        };
        assert_eq!(get.kvs.len(), 1);
        assert_eq!(get.count, 1);
        let TxnOpResponse::Delete(delete) = &txn.responses[2] else {
            panic!("expected a delete response, got {:?}", txn.responses[2]);
        };
        assert_eq!(delete.deleted, 1);
        let TxnOpResponse::Txn(nested) = &txn.responses[3] else {
            panic!("expected a nested response, got {:?}", txn.responses[3]);
        };
        // etcd attaches headers only to the top-level transaction.
        assert_eq!(nested.header, ResponseHeader::default());
        assert!(!nested.succeeded);
        assert!(nested.responses.is_empty());
    }

    #[test]
    fn txn_response_defaults_when_the_store_answers_without_details() {
        let txn = TxnResponse::from(etcd_client::TxnResponse(PbTxnResponse::default()));
        assert_eq!(txn.header, ResponseHeader::default());
        assert!(!txn.succeeded);
        assert!(txn.responses.is_empty());
    }

    #[test]
    fn lease_responses_copy_every_field() {
        let header = PbResponseHeader {
            revision: 9,
            ..Default::default()
        };
        let grant =
            LeaseGrantResponse::from(etcd_client::LeaseGrantResponse(PbLeaseGrantResponse {
                header: Some(header),
                id: 7587899612803033890,
                ttl: 60,
                error: String::new(),
            }));
        assert_eq!(grant.id, 7587899612803033890);
        assert_eq!(grant.ttl, 60);
        assert_eq!(grant.header.revision, 9);

        let revoke =
            LeaseRevokeResponse::from(etcd_client::LeaseRevokeResponse(PbLeaseRevokeResponse {
                header: Some(header),
            }));
        assert_eq!(revoke.header.revision, 9);

        let ttl = LeaseTimeToLiveResponse::from(etcd_client::LeaseTimeToLiveResponse(
            PbLeaseTimeToLiveResponse {
                header: Some(header),
                id: 7587899612803033890,
                ttl: 57,
                granted_ttl: 60,
                keys: vec![b"k/b2".to_vec(), b"k/b5".to_vec()],
            },
        ));
        assert_eq!(ttl.ttl, 57);
        assert_eq!(ttl.granted_ttl, 60);
        assert_eq!(ttl.keys, vec![b"k/b2".to_vec(), b"k/b5".to_vec()]);

        let renewal = LeaseKeepAliveResponse::from(etcd_client::LeaseKeepAliveResponse(
            PbLeaseKeepAliveResponse {
                header: Some(header),
                id: 7587899612803033890,
                ttl: 60,
            },
        ));
        assert_eq!(renewal.ttl, 60);
        assert_eq!(renewal.header.revision, 9);
    }

    #[test]
    fn lease_responses_default_to_zero_without_a_header() {
        let grant = LeaseGrantResponse::from(etcd_client::LeaseGrantResponse(
            PbLeaseGrantResponse::default(),
        ));
        assert_eq!(grant.id, 0);
        assert_eq!(grant.ttl, 0);
        assert_eq!(grant.header, ResponseHeader::default());

        // A gone lease: the remaining TTL passes through as -1; turning it
        // into `None` is the client's decision.
        let ttl = LeaseTimeToLiveResponse::from(etcd_client::LeaseTimeToLiveResponse(
            PbLeaseTimeToLiveResponse {
                id: 123456789098,
                ttl: -1,
                ..Default::default()
            },
        ));
        assert_eq!(ttl.ttl, -1);
        assert!(ttl.keys.is_empty());
    }

    #[test]
    fn put_event_carries_kv_without_prev() {
        let ev = etcd_client::Event(PbEvent {
            r#type: 0, // PUT
            kv: Some(pb_kv(b"k", b"v")),
            prev_kv: None,
        });
        let event = Event::from(&ev);
        assert_eq!(event.event_type, EventType::Put);
        assert_eq!(event.event_type.name(), "PUT");
        assert_eq!(event.kv.as_ref().unwrap().value, b"v".to_vec());
        assert!(event.prev_kv.is_none());
    }

    #[test]
    fn delete_event_maps_the_type_and_prev() {
        let ev = etcd_client::Event(PbEvent {
            r#type: 1, // DELETE
            kv: Some(pb_kv(b"k", b"")),
            prev_kv: Some(pb_kv(b"k", b"old")),
        });
        let event = Event::from(&ev);
        assert_eq!(event.event_type, EventType::Delete);
        assert_eq!(event.event_type.name(), "DELETE");
        assert_eq!(event.kv.as_ref().unwrap().key, b"k".to_vec());
        assert_eq!(event.prev_kv.unwrap().value, b"old".to_vec());
    }

    #[test]
    fn event_without_kv_yields_none_fields() {
        let ev = etcd_client::Event(PbEvent::default());
        let event = Event::from(&ev);
        assert_eq!(event.event_type, EventType::Put);
        assert!(event.kv.is_none());
        assert!(event.prev_kv.is_none());
    }
    #[test]
    fn permission_types_map_to_names_and_decimal_strings() {
        use crate::model::{Permission, perm_type_name};
        use etcd_client::PermissionType;
        let make = |perm_type: PermissionType, range_end: &[u8]| {
            etcd_client::Permission::new(perm_type, b"k".to_vec())
                .with_range_end(range_end.to_vec())
        };
        assert_eq!(
            Permission::from(&make(PermissionType::Read, b"")).perm_type,
            "READ"
        );
        assert_eq!(
            Permission::from(&make(PermissionType::Write, b"")).perm_type,
            "WRITE"
        );
        assert_eq!(
            Permission::from(&make(PermissionType::Readwrite, b"w0")).perm_type,
            "READWRITE"
        );
        let perm = Permission::from(&make(PermissionType::Readwrite, b"w0"));
        assert_eq!(perm.key, b"k");
        assert_eq!(perm.range_end, b"w0");
        // A third-party client may store a type the protocol does not know;
        // the stored i32 comes back as its decimal string.
        assert_eq!(perm_type_name(0), "READ");
        assert_eq!(perm_type_name(1), "WRITE");
        assert_eq!(perm_type_name(2), "READWRITE");
        assert_eq!(perm_type_name(7), "7");
        assert_eq!(perm_type_name(-1), "-1");
    }

    #[test]
    fn header_only_auth_responses_carry_the_header() {
        use crate::model::AuthResponse;
        use etcd_client::proto::PbResponseHeader;
        let header = Some(PbResponseHeader {
            revision: 7,
            ..Default::default()
        });
        let enable =
            etcd_client::AuthEnableResponse(etcd_client::proto::PbAuthEnableResponse { header });
        assert_eq!(AuthResponse::from(enable).header.revision, 7);
        let grant = etcd_client::RoleGrantPermissionResponse(
            etcd_client::proto::PbAuthRoleGrantPermissionResponse { header: None },
        );
        assert_eq!(AuthResponse::from(grant).header, Default::default());
    }
}
