#[path = "../tests/common/mod.rs"]
mod common;
#[allow(dead_code)]
#[path = "../tests/frames/mod.rs"]
mod frames;
#[path = "../src/serializer.rs"]
mod serializer;
#[path = "../src/update_capnp.rs"]
mod update_capnp;

use arancini_lib::state_store::{memory::MemoryStore, store::StateStore};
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

fn path_churn(c: &mut Criterion) {
    let mut group = c.benchmark_group("route_tracking");
    for count in [1u32, 8192] {
        let mut update = common::route(4);
        let (router, peer) = (update.router_addr, update.peer_key());
        let mut memory = MemoryStore::new();
        for id in 0..count {
            update.path_id = Some(id);
            assert!(memory.update(&router, &peer, &update));
        }
        group.bench_function(BenchmarkId::new("withdraw_reannounce", count), |b| {
            b.iter(|| {
                update.announced = false;
                black_box(memory.update(&router, &peer, &update));
                update.announced = true;
                black_box(memory.update(&router, &peer, &update));
            })
        });
    }
    group.finish();
}

fn negotiated(c: &mut Criterion) {
    use arancini_lib::session::RouteSession;
    let mut session = RouteSession::default();
    session.decode(&mut frames::peer_up(2, 1, 2)).unwrap();
    let mp = frames::ipv6(Some(0x8000_0001), false);
    let mut group = c.benchmark_group("route_decoder");
    for (carrier, packet) in [
        (
            "classic",
            frames::update(0, &frames::ipv4(None), &[], false),
        ),
        ("mp", frames::update(0, &[], &mp, false)),
        ("mixed", frames::update(0, &frames::ipv4(None), &mp, false)),
    ] {
        group.bench_function(carrier, |b| {
            b.iter(|| session.decode(&mut black_box(packet.clone())).unwrap())
        });
    }
    group.finish();
}
fn mixed_routes(c: &mut Criterion) {
    use arancini_lib::update::{decode_updates, new_metadata};
    use bgpkit_parser::bmp::messages::BmpMessageBody;
    use criterion::BatchSize;

    let classic = (1..=64)
        .flat_map(|i| [32, 192, 0, 2, i])
        .collect::<Vec<u8>>();
    let v6 = frames::ipv6(None, true);
    let mut group = c.benchmark_group("route_projection");
    for (label, mut frame) in [
        ("disjoint", frames::update(0, &classic, &v6, false)),
        ("overlap", frames::update_mixed(0, &classic, &[], &classic)),
    ] {
        let data = bgpkit_parser::parse_bmp_msg(&mut frame).unwrap();
        let meta = new_metadata("192.0.2.1:11019".parse().unwrap(), &data).unwrap();
        let BmpMessageBody::RouteMonitoring(message) = data.message_body else {
            panic!("expected UPDATE")
        };
        group.bench_function(label, |b| {
            b.iter_batched(
                || (message.clone(), meta.clone()),
                |(msg, metadata)| decode_updates(msg, metadata).unwrap(),
                BatchSize::SmallInput,
            )
        });
    }
    group.finish();
}

criterion_group!(benches, encode, path_churn, negotiated, mixed_routes);
criterion_main!(benches);
