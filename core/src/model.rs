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

/// The response to a put.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PutResponse {
    pub header: ResponseHeader,
}

impl From<etcd_client::PutResponse> for PutResponse {
    fn from(resp: etcd_client::PutResponse) -> Self {
        Self {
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

#[cfg(test)]
mod tests {
    use super::{Event, EventType, KeyValue, PutResponse, ResponseHeader};
    use etcd_client::proto::{PbEvent, PbKeyValue, PbPutResponse, PbResponseHeader};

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
}
