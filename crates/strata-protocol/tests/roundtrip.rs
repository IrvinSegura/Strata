//! Every message survives encoding and decoding, and no input makes decoding panic.

use proptest::collection::vec;
use proptest::prelude::*;
use strata_protocol::{
    ErrorCode, Request, Response, decode_request, decode_response, encode_request, encode_response,
};

fn bytes() -> impl Strategy<Value = Vec<u8>> {
    vec(any::<u8>(), 0..64)
}

fn request() -> impl Strategy<Value = Request> {
    prop_oneof![
        Just(Request::Ping),
        bytes().prop_map(|key| Request::Get { key }),
        (bytes(), bytes()).prop_map(|(key, value)| Request::Put { key, value }),
        bytes().prop_map(|key| Request::Delete { key }),
        (bytes(), bytes(), any::<u32>()).prop_map(|(start, end, limit)| Request::Scan {
            start,
            end,
            limit
        }),
        Just(Request::Status),
        (any::<u64>(), ".{0,40}").prop_map(|(id, address)| Request::AddMember { id, address }),
        any::<u64>().prop_map(|id| Request::RemoveMember { id }),
        ".{0,40}".prop_map(|name| Request::Checkpoint { name }),
        bytes().prop_map(|token| Request::Auth { token }),
        (
            bytes(),
            prop::option::of(bytes()),
            prop::option::of(bytes())
        )
            .prop_map(|(key, expected, value)| Request::CompareAndSet {
                key,
                expected,
                value,
            }),
    ]
}

fn response() -> impl Strategy<Value = Response> {
    prop_oneof![
        Just(Response::Ok),
        bytes().prop_map(Response::Value),
        Just(Response::NotFound),
        (any::<u8>(), ".{0,40}").prop_map(|(code, message)| Response::Error {
            code: ErrorCode::from_u8(code),
            message,
        }),
        // An empty address means no leader is known, so it decodes as `None`.
        prop::option::of(".{1,40}").prop_map(|leader| Response::NotLeader { leader }),
        // An empty next key means the scan is over, so it decodes as `None`.
        (
            vec((bytes(), bytes()), 0..8),
            prop::option::of(vec(any::<u8>(), 1..16))
        )
            .prop_map(|(pairs, next)| Response::Entries { pairs, next }),
        vec((".{0,20}", ".{0,40}"), 0..8).prop_map(Response::Status),
        prop::option::of(bytes()).prop_map(|current| Response::Mismatch { current }),
    ]
}

fn strip_header(frame: &[u8]) -> &[u8] {
    let len = u32::from_be_bytes(frame[..4].try_into().unwrap()) as usize;
    assert_eq!(len, frame.len() - 4);
    &frame[4..]
}

proptest! {
    #[test]
    fn requests_round_trip(id in any::<u64>(), request in request()) {
        let mut frame = Vec::new();
        encode_request(id, &request, &mut frame).unwrap();
        prop_assert_eq!(decode_request(strip_header(&frame)), Ok((id, request)));
    }

    #[test]
    fn responses_round_trip(id in any::<u64>(), response in response()) {
        let mut frame = Vec::new();
        encode_response(id, &response, &mut frame).unwrap();
        prop_assert_eq!(decode_response(strip_header(&frame)), Ok((id, response)));
    }

    #[test]
    fn decoding_arbitrary_bytes_never_panics(body in vec(any::<u8>(), 0..64)) {
        let _ = decode_request(&body);
        let _ = decode_response(&body);
    }
}
