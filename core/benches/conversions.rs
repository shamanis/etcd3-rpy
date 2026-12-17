//! Criterion benches for the hot conversion paths: a key-value pair, a
//! watch event, a ranged-read answer, a transaction answer and the lease
//! answers crossing from the client crate into the library model.

use criterion::{Criterion, criterion_group, criterion_main};
use etcd3_rpy_core::model::{
    AuthResponse, Event, GetResponse, KeyValue, LeaseGrantResponse, LeaseKeepAliveResponse,
    LeaseTimeToLiveResponse, RoleGetResponse, TxnResponse, UserGetResponse,
};

fn sample_kv() -> etcd_client::KeyValue {
    etcd_client::KeyValue(etcd_client::proto::PbKeyValue {
        key: b"cluster/etcd3-rpy/some/key".to_vec(),
        value: b"0123456789abcdef0123456789abcdef".to_vec(),
        create_revision: 10,
        mod_revision: 12,
        version: 3,
        lease: 77,
    })
}

fn sample_event() -> etcd_client::Event {
    etcd_client::Event(etcd_client::proto::PbEvent {
        r#type: 0, // PUT
        kv: Some(etcd_client::proto::PbKeyValue {
            key: b"cluster/etcd3-rpy/some/key".to_vec(),
            value: b"0123456789abcdef0123456789abcdef".to_vec(),
            create_revision: 10,
            mod_revision: 12,
            version: 3,
            lease: 77,
        }),
        prev_kv: None,
    })
}

/// A ranged-read answer of 100 pairs, the shape a paged read of a large
/// prefix produces.
fn sample_get_response() -> etcd_client::GetResponse {
    let kvs: Vec<etcd_client::proto::PbKeyValue> = (0..100)
        .map(|index| etcd_client::proto::PbKeyValue {
            key: format!("cluster/etcd3-rpy/key/{index}").into_bytes(),
            value: b"0123456789abcdef0123456789abcdef".to_vec(),
            create_revision: 10,
            mod_revision: 12,
            version: 3,
            lease: 77,
        })
        .collect();
    etcd_client::GetResponse(etcd_client::proto::PbRangeResponse {
        header: Some(etcd_client::proto::PbResponseHeader {
            cluster_id: 1,
            member_id: 2,
            revision: 3,
            raft_term: 4,
        }),
        kvs,
        more: true,
        count: 100,
    })
}

/// A transaction answer of 20 operations — puts, a read, a delete and one
/// nested transaction — the shape a batched write produces.
fn sample_txn_response() -> etcd_client::TxnResponse {
    let mut responses: Vec<etcd_client::proto::PbResponseOp> = (0..17)
        .map(|index| etcd_client::proto::PbResponseOp {
            response: Some(etcd_client::proto::PbTxnOpResponse::ResponsePut(
                etcd_client::proto::PbPutResponse {
                    header: Some(etcd_client::proto::PbResponseHeader {
                        revision: (index + 1) as i64,
                        ..Default::default()
                    }),
                    prev_kv: None,
                },
            )),
        })
        .collect();
    responses.push(etcd_client::proto::PbResponseOp {
        response: Some(etcd_client::proto::PbTxnOpResponse::ResponseRange(
            etcd_client::proto::PbRangeResponse {
                header: Some(etcd_client::proto::PbResponseHeader {
                    revision: 18,
                    ..Default::default()
                }),
                kvs: vec![etcd_client::proto::PbKeyValue {
                    key: b"txn/read/key".to_vec(),
                    value: b"0123456789abcdef0123456789abcdef".to_vec(),
                    create_revision: 10,
                    mod_revision: 12,
                    version: 3,
                    lease: 77,
                }],
                count: 1,
                more: false,
            },
        )),
    });
    responses.push(etcd_client::proto::PbResponseOp {
        response: Some(etcd_client::proto::PbTxnOpResponse::ResponseDeleteRange(
            etcd_client::proto::PbDeleteResponse {
                header: Some(etcd_client::proto::PbResponseHeader {
                    revision: 19,
                    ..Default::default()
                }),
                deleted: 1,
                prev_kvs: Vec::new(),
            },
        )),
    });
    responses.push(etcd_client::proto::PbResponseOp {
        response: Some(etcd_client::proto::PbTxnOpResponse::ResponseTxn(
            etcd_client::proto::PbTxnResponse {
                succeeded: false,
                ..Default::default()
            },
        )),
    });
    etcd_client::TxnResponse(etcd_client::proto::PbTxnResponse {
        header: Some(etcd_client::proto::PbResponseHeader {
            cluster_id: 1,
            member_id: 2,
            revision: 21,
            raft_term: 4,
        }),
        succeeded: true,
        responses,
    })
}

/// A time-to-live answer carrying 100 attached keys, the shape a lease
/// over a large set of members produces.
fn sample_lease_time_to_live() -> etcd_client::LeaseTimeToLiveResponse {
    let keys: Vec<Vec<u8>> = (0..100)
        .map(|index| format!("members/etcd3-rpy/{index}").into_bytes())
        .collect();
    etcd_client::LeaseTimeToLiveResponse(etcd_client::proto::PbLeaseTimeToLiveResponse {
        header: Some(etcd_client::proto::PbResponseHeader {
            cluster_id: 1,
            member_id: 2,
            revision: 3,
            raft_term: 4,
        }),
        id: 7587899612803033890,
        ttl: 57,
        granted_ttl: 60,
        keys,
    })
}

fn bench_kv_conversion(c: &mut Criterion) {
    let wrapper = sample_kv();
    c.bench_function("kv_conversion/from_reference", |b| {
        b.iter(|| KeyValue::from(&wrapper))
    });
}

fn bench_lease_conversions(c: &mut Criterion) {
    let grant = etcd_client::LeaseGrantResponse(etcd_client::proto::PbLeaseGrantResponse {
        header: Some(etcd_client::proto::PbResponseHeader {
            cluster_id: 1,
            member_id: 2,
            revision: 3,
            raft_term: 4,
        }),
        id: 7587899612803033890,
        ttl: 60,
        error: String::new(),
    });
    let ttl = sample_lease_time_to_live();
    let renewal =
        etcd_client::LeaseKeepAliveResponse(etcd_client::proto::PbLeaseKeepAliveResponse {
            header: Some(etcd_client::proto::PbResponseHeader {
                cluster_id: 1,
                member_id: 2,
                revision: 3,
                raft_term: 4,
            }),
            id: 7587899612803033890,
            ttl: 60,
        });
    c.bench_function("lease_conversion/grant", |b| {
        b.iter(|| LeaseGrantResponse::from(grant.clone()))
    });
    c.bench_function("lease_conversion/time_to_live_100_keys", |b| {
        b.iter(|| LeaseTimeToLiveResponse::from(ttl.clone()))
    });
    c.bench_function("lease_conversion/keep_alive", |b| {
        b.iter(|| LeaseKeepAliveResponse::from(renewal.clone()))
    });
}

fn bench_event_conversion(c: &mut Criterion) {
    let wrapper = sample_event();
    c.bench_function("event_conversion/from_reference", |b| {
        b.iter(|| Event::from(&wrapper))
    });
}

fn bench_get_response_conversion(c: &mut Criterion) {
    let wrapper = sample_get_response();
    c.bench_function("get_response_conversion/100_pairs", |b| {
        b.iter(|| GetResponse::from(wrapper.clone()))
    });
}

fn bench_txn_response_conversion(c: &mut Criterion) {
    let wrapper = sample_txn_response();
    c.bench_function("txn_response_conversion/20_ops", |b| {
        b.iter(|| TxnResponse::from(wrapper.clone()))
    });
}

fn bench_auth_conversions(c: &mut Criterion) {
    let header = Some(etcd_client::proto::PbResponseHeader {
        cluster_id: 1,
        member_id: 2,
        revision: 3,
        raft_term: 4,
    });
    let user_get = etcd_client::UserGetResponse(etcd_client::proto::PbAuthUserGetResponse {
        header,
        roles: Vec::new(),
    });
    let role_get = etcd_client::RoleGetResponse(etcd_client::proto::PbAuthRoleGetResponse {
        header,
        perm: Vec::new(),
    });
    let enable =
        etcd_client::AuthEnableResponse(etcd_client::proto::PbAuthEnableResponse { header });
    c.bench_function("auth_conversion/user_get", |b| {
        b.iter(|| UserGetResponse::from(user_get.clone()))
    });
    c.bench_function("auth_conversion/role_get", |b| {
        b.iter(|| RoleGetResponse::from(role_get.clone()))
    });
    c.bench_function("auth_conversion/header_only", |b| {
        b.iter(|| AuthResponse::from(enable.clone()))
    });
}

criterion_group!(
    benches,
    bench_kv_conversion,
    bench_event_conversion,
    bench_get_response_conversion,
    bench_txn_response_conversion,
    bench_lease_conversions,
    bench_auth_conversions
);
criterion_main!(benches);
