#[path = "../tests/common/mod.rs"]
mod common;
#[path = "../src/serializer.rs"]
mod serializer;
#[path = "../src/update_capnp.rs"]
mod update_capnp;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use serializer::{serialize_update, serialize_update_into};
use std::hint::black_box;
use std::sync::Arc;

fn encode(c: &mut Criterion) {
    let mut group = c.benchmark_group("route");
    for count in [4, 64, 512] {
        let mut route = common::route(count);
        let attrs = Arc::make_mut(&mut route.attrs);
        attrs.multi_exit_discriminator = Some(0);
        attrs.next_hop = Some("2001:db8::3".parse().unwrap());
        attrs.local_preference = Some(120);
        group.bench_with_input(BenchmarkId::new("owned", count), &route, |b, route| {
            b.iter(|| serialize_update(black_box(route)));
        });
        let mut buf = Vec::new();
        group.bench_with_input(BenchmarkId::new("reuse", count), &route, |b, route| {
            b.iter(|| {
                serialize_update_into(black_box(route), &mut buf);
                black_box(&buf);
            });
        });
    }
    group.finish();
}

criterion_group!(benches, encode);
criterion_main!(benches);
