//! Encoding and decoding of client requests and responses, the work the server does on
//! every frame besides the storage call.
//!
//! ```text
//! cargo bench -p strata-protocol
//! ```

#![allow(missing_docs)]

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use strata_protocol::{
    Request, Response, decode_request, decode_response, encode_request, encode_response,
};

fn requests(size: usize) -> [(&'static str, Request); 2] {
    let key = b"user:000000012345".to_vec();
    [
        ("get", Request::Get { key: key.clone() }),
        (
            "put",
            Request::Put {
                key,
                value: vec![0xab; size],
            },
        ),
    ]
}

fn codec(c: &mut Criterion) {
    let mut group = c.benchmark_group("request");
    for size in [100, 4096] {
        for (name, request) in requests(size) {
            let mut buf = Vec::new();
            encode_request(1, &request, &mut buf).expect("encode");
            group.throughput(Throughput::Bytes(buf.len() as u64));
            let id = format!("{name}/{size}");
            group.bench_function(BenchmarkId::new("encode", &id), |b| {
                b.iter(|| {
                    buf.clear();
                    encode_request(black_box(1), black_box(&request), &mut buf).expect("encode");
                });
            });
            // The body follows the 4-byte length.
            let frame = buf.clone();
            group.bench_function(BenchmarkId::new("decode", &id), |b| {
                b.iter(|| black_box(decode_request(black_box(&frame[4..])).expect("decode")));
            });
        }
    }
    group.finish();

    let mut group = c.benchmark_group("response");
    for size in [100, 4096] {
        let response = Response::Value(vec![0xab; size]);
        let mut buf = Vec::new();
        encode_response(1, &response, &mut buf).expect("encode");
        group.throughput(Throughput::Bytes(buf.len() as u64));
        group.bench_function(BenchmarkId::new("encode/value", size), |b| {
            b.iter(|| {
                buf.clear();
                encode_response(black_box(1), black_box(&response), &mut buf).expect("encode");
            });
        });
        let frame = buf.clone();
        group.bench_function(BenchmarkId::new("decode/value", size), |b| {
            b.iter(|| black_box(decode_response(black_box(&frame[4..])).expect("decode")));
        });
    }
    group.finish();
}

criterion_group!(benches, codec);
criterion_main!(benches);
