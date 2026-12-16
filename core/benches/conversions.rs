//! Criterion benches for the hot conversion paths: a key-value pair, a
//! watch event and a ranged-read answer crossing from the client crate
//! into the library model.

use criterion::{Criterion, criterion_group, criterion_main};
use etcd3_rpy_core::model::{Event, GetResponse, KeyValue};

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

fn bench_kv_conversion(c: &mut Criterion) {
    let wrapper = sample_kv();
    c.bench_function("kv_conversion/from_reference", |b| {
        b.iter(|| KeyValue::from(&wrapper))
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

criterion_group!(
    benches,
    bench_kv_conversion,
    bench_event_conversion,
    bench_get_response_conversion
);
criterion_main!(benches);
