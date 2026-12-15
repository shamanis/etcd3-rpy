//! Criterion benches for the hot conversion paths: a key-value pair and a
//! watch event crossing from the client crate into the library model.

use criterion::{Criterion, criterion_group, criterion_main};
use etcd3_rpy_core::model::{Event, KeyValue};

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

criterion_group!(benches, bench_kv_conversion, bench_event_conversion);
criterion_main!(benches);
