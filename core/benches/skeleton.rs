//! Placeholder benchmark so the criterion harness is wired up before the
//! first hot path exists. Replace with real benches when type conversion and
//! serialization land.

use criterion::{Criterion, criterion_group, criterion_main};

fn skeleton(c: &mut Criterion) {
    c.bench_function("skeleton/noop", |b| b.iter(|| std::hint::black_box(0u64)));
}

criterion_group!(benches, skeleton);
criterion_main!(benches);
