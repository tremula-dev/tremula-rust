use std::collections::BTreeMap;

use tremula::cbor::{decode_error, decode_value, encode_error, encode_value};
use tremula::{
    tremula_map, Frame, FrameFlags, FrameType, Map, Request, ShardRouter, TremulaError, Value,
    WriteIdTracker,
};

fn decode_hex(hex: &str) -> Vec<u8> {
    let cleaned: String = hex.chars().filter(|c| !c.is_whitespace()).collect();
    assert_eq!(cleaned.len() % 2, 0, "hex length must be even");
    (0..cleaned.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&cleaned[i..i + 2], 16).unwrap())
        .collect()
}

fn encode_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn official_test_vectors_all_14() {
    // 1. Request 1: ["ping"]
    {
        let raw = decode_hex("11 00 0001 00000006 816470696e67");
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Request);
        assert_eq!(frame.flags, FrameFlags::NONE);
        assert_eq!(frame.id, 1);
        let req = Request::decode_cbor(&frame.payload).unwrap();
        assert_eq!(req, Request::new("ping"));

        let reencoded = Frame::new(FrameType::Request, FrameFlags::NONE, 1, req.encode_cbor())
            .encode()
            .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 2. Response 1: "pong"
    {
        let raw = decode_hex("12 00 0001 00000005 64706f6e67");
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Response);
        assert_eq!(frame.flags, FrameFlags::NONE);
        assert_eq!(frame.id, 1);
        let val = decode_value(&frame.payload).unwrap();
        assert_eq!(val, Value::from("pong"));

        let reencoded = Frame::new(FrameType::Response, FrameFlags::NONE, 1, encode_value(&val))
            .encode()
            .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 3. Request 2: ["get", "sessions.s1.user"]
    {
        let raw = decode_hex("11 00 0002 00000016 82636765747073657373696f6e732e73312e75736572");
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Request);
        assert_eq!(frame.id, 2);
        let req = Request::decode_cbor(&frame.payload).unwrap();
        assert_eq!(req, Request::new("get").with_path("sessions.s1.user"));

        let reencoded = Frame::new(FrameType::Request, FrameFlags::NONE, 2, req.encode_cbor())
            .encode()
            .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 4. Request 3: ["set", "sessions.s1.n", 5, {"ttl_ms": 60000}]
    {
        let raw = decode_hex(
            "11 00 0003 0000001f 84637365746d73657373696f6e732e73312e6e05a16674746c5f6d7319ea60",
        );
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Request);
        assert_eq!(frame.id, 3);
        let req = Request::decode_cbor(&frame.payload).unwrap();
        let expected = Request::new("set")
            .with_path("sessions.s1.n")
            .with_value(5)
            .with_opt("ttl_ms", 60_000);
        assert_eq!(req, expected);

        let reencoded = Frame::new(
            FrameType::Request,
            FrameFlags::NONE,
            3,
            expected.encode_cbor(),
        )
        .encode()
        .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 5. Response 3: true
    {
        let raw = decode_hex("12 00 0003 00000001 f5");
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Response);
        assert_eq!(frame.id, 3);
        let val = decode_value(&frame.payload).unwrap();
        assert_eq!(val, Value::Bool(true));

        let reencoded = Frame::new(FrameType::Response, FrameFlags::NONE, 3, encode_value(&val))
            .encode()
            .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 6. Request 4: ["expire", "a", null, {"ttl_ms": 1000}]
    {
        let raw = decode_hex("11 00 0004 00000016 84666578706972656161f6a16674746c5f6d731903e8");
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Request);
        assert_eq!(frame.id, 4);
        let req = Request::decode_cbor(&frame.payload).unwrap();
        let expected = Request::new("expire")
            .with_path("a")
            .with_opt("ttl_ms", 1_000);
        assert_eq!(req, expected);

        let reencoded = Frame::new(
            FrameType::Request,
            FrameFlags::NONE,
            4,
            expected.encode_cbor(),
        )
        .encode()
        .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 7. Request 0 NO_REPLY: ["incr", "hits"]
    {
        let raw = decode_hex("11 01 0000 0000000b 8264696e63726468697473");
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Request);
        assert_eq!(frame.flags, FrameFlags::NO_REPLY);
        assert_eq!(frame.id, 0);
        let req = Request::decode_cbor(&frame.payload).unwrap();
        assert_eq!(req, Request::new("incr").with_path("hits"));

        let reencoded = Frame::new(
            FrameType::Request,
            FrameFlags::NO_REPLY,
            0,
            req.encode_cbor(),
        )
        .encode()
        .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 8. Error 5: {"code": "WRONGTYPE", "message": "not a list"}
    {
        let raw = decode_hex(
            "13 00 0005 00000023 a264636f64656957524f4e4754595045676d6573736167656a6e6f742061206c697374",
        );
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Error);
        assert_eq!(frame.flags, FrameFlags::NONE);
        assert_eq!(frame.id, 5);
        let err = decode_error(&frame.payload).unwrap();
        match err {
            TremulaError::WrongType(msg) => assert_eq!(msg, "not a list"),
            other => panic!("expected WrongType, got {other:?}"),
        }

        let reencoded = Frame::new(
            FrameType::Error,
            FrameFlags::NONE,
            5,
            encode_error("WRONGTYPE", "not a list"),
        )
        .encode()
        .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 9. Request 6: ["watch", "a"]
    {
        let raw = decode_hex("11 00 0006 00000009 826577617463686161");
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Request);
        assert_eq!(frame.id, 6);
        let req = Request::decode_cbor(&frame.payload).unwrap();
        assert_eq!(req, Request::new("watch").with_path("a"));

        let reencoded = Frame::new(FrameType::Request, FrameFlags::NONE, 6, req.encode_cbor())
            .encode()
            .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 10. Response 6: {"path": "a"}
    {
        let raw = decode_hex("12 00 0006 00000008 a164706174686161");
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Response);
        assert_eq!(frame.id, 6);
        let val = decode_value(&frame.payload).unwrap();
        let expected = Value::Map(tremula_map! { "path" => "a" });
        assert_eq!(val, expected);

        let reencoded = Frame::new(
            FrameType::Response,
            FrameFlags::NONE,
            6,
            encode_value(&expected),
        )
        .encode()
        .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 11. Push 6: {"kind": "watch", "event": "change", "op": "set", "path": "a.b", "value": 1}
    {
        let raw = decode_hex(
            "14 00 0006 00000030 a5646b696e64657761746368656576656e74666368616e6765626f7063736574647061746863612e626576616c756501",
        );
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Push);
        assert_eq!(frame.flags, FrameFlags::NONE);
        assert_eq!(frame.id, 6);
        let val = decode_value(&frame.payload).unwrap();
        let expected = Value::Map(tremula_map! {
            "kind" => "watch",
            "event" => "change",
            "op" => "set",
            "path" => "a.b",
            "value" => 1,
        });
        assert_eq!(val, expected);
        // Round-trip encode/decode preserves exact map equality.
        let rt = decode_value(&encode_value(&val)).unwrap();
        assert_eq!(rt, expected);
    }

    // 12. Push 6 END_OF_STREAM: {"kind": "watch", "event": "closed", "path": "a", "reason": "lagged"}
    {
        let raw = decode_hex(
            "14 08 0006 0000002e a4646b696e64657761746368656576656e7466636c6f7365646470617468616166726561736f6e666c6167676564",
        );
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Push);
        assert_eq!(frame.flags, FrameFlags::END_OF_STREAM);
        assert_eq!(frame.id, 6);
        let val = decode_value(&frame.payload).unwrap();
        let expected = Value::Map(tremula_map! {
            "kind" => "watch",
            "event" => "closed",
            "path" => "a",
            "reason" => "lagged",
        });
        assert_eq!(val, expected);
        let rt = decode_value(&encode_value(&val)).unwrap();
        assert_eq!(rt, expected);
    }

    // 13. Response 7: Set{"a", 1.5}
    {
        let raw = decode_hex("12 00 0007 0000000f d90102826161fb3ff8000000000000");
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Response);
        assert_eq!(frame.id, 7);
        let val = decode_value(&frame.payload).unwrap();
        let expected = Value::Set(vec![Value::from("a"), Value::Float(1.5)]);
        assert_eq!(val, expected);

        let reencoded = Frame::new(
            FrameType::Response,
            FrameFlags::NONE,
            7,
            encode_value(&expected),
        )
        .encode()
        .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }

    // 14. Response 8: Time 2026-01-02T03:04:05.000000000Z
    {
        let raw = decode_hex(
            "12 00 0008 00000021 c0781e323032362d30312d30325430333a30343a30352e3030303030303030305a",
        );
        let frame = Frame::decode(&raw).unwrap();
        assert_eq!(frame.frame_type, FrameType::Response);
        assert_eq!(frame.id, 8);
        let val = decode_value(&frame.payload).unwrap();
        let expected = Value::Time("2026-01-02T03:04:05.000000000Z".into());
        assert_eq!(val, expected);

        let reencoded = Frame::new(
            FrameType::Response,
            FrameFlags::NONE,
            8,
            encode_value(&expected),
        )
        .encode()
        .unwrap();
        assert_eq!(encode_hex(&reencoded), encode_hex(&raw));
    }
}

#[test]
fn cbor_edge_cases_and_strict_rejections() {
    // Full i64 extremes and boundary integers.
    for n in [
        i64::MIN,
        i64::MIN + 1,
        -65_537,
        -65_536,
        -256,
        -25,
        -24,
        -1,
        0,
        1,
        23,
        24,
        255,
        256,
        65_535,
        65_536,
        i64::MAX,
    ] {
        let enc = encode_value(&Value::Int(n));
        assert_eq!(decode_value(&enc).unwrap(), Value::Int(n));
    }

    // Undefined (0xf7) accepted as Null.
    assert_eq!(decode_value(&[0xf7]).unwrap(), Value::Null);

    // Half-precision float 1.5 (0xf9 3e 00) and single-precision float 2.25 (0xfa 40 10 00 00).
    assert_eq!(
        decode_value(&[0xf9, 0x3e, 0x00]).unwrap(),
        Value::Float(1.5)
    );
    assert_eq!(
        decode_value(&[0xfa, 0x40, 0x10, 0x00, 0x00]).unwrap(),
        Value::Float(2.25)
    );

    // Tag 1 epoch integer (2026-01-02T03:04:05Z = 1767323045).
    let mut epoch_cbor = vec![0xc1];
    epoch_cbor.extend_from_slice(&encode_value(&Value::Int(1_767_323_045)));
    assert_eq!(
        decode_value(&epoch_cbor).unwrap(),
        Value::Time("2026-01-02T03:04:05Z".into())
    );

    // Tag 1 epoch float with half second.
    let mut epoch_float = vec![0xc1];
    epoch_float.extend_from_slice(&encode_value(&Value::Float(1_767_323_045.5)));
    assert_eq!(
        decode_value(&epoch_float).unwrap(),
        Value::Time("2026-01-02T03:04:05.500000000Z".into())
    );

    // Reject indefinite-length array, map, text, bytes.
    for bad in [
        vec![0x9f, 0xff],
        vec![0xbf, 0xff],
        vec![0x7f, 0xff],
        vec![0x5f, 0xff],
    ] {
        assert!(matches!(decode_value(&bad), Err(TremulaError::Protocol(_))));
    }

    // Reject unsupported tag (e.g. tag 42).
    assert!(matches!(
        decode_value(&[0xd8, 42, 0x01]),
        Err(TremulaError::Protocol(_))
    ));

    // Reject duplicate map keys: {"a": 1, "a": 2}
    let dup_map = decode_hex("a2 6161 01 6161 02");
    assert!(matches!(
        decode_value(&dup_map),
        Err(TremulaError::Protocol(_))
    ));

    // Reject non-text map key: {1: "a"}
    let int_key_map = decode_hex("a1 01 6161");
    assert!(matches!(
        decode_value(&int_key_map),
        Err(TremulaError::Protocol(_))
    ));

    // Reject trailing bytes.
    assert!(matches!(
        decode_value(&[0xf5, 0x00]),
        Err(TremulaError::Protocol(_))
    ));

    // Reject invalid frame flag combinations.
    assert!(Frame::new(
        FrameType::Request,
        FrameFlags::NO_REPLY,
        1,
        vec![0x81, 0x64, b'p', b'i', b'n', b'g']
    )
    .encode()
    .is_err());
    assert!(Frame::new(
        FrameType::Request,
        FrameFlags::NONE,
        0,
        vec![0x81, 0x64, b'p', b'i', b'n', b'g']
    )
    .encode()
    .is_err());
    assert!(Frame::new(
        FrameType::Response,
        FrameFlags::END_OF_STREAM,
        1,
        vec![0xf5]
    )
    .encode()
    .is_err());
}

#[test]
fn official_slot_routing_test_vectors() {
    let mut rules = BTreeMap::new();
    rules.insert("sessions".to_owned(), 2);
    let router = ShardRouter::new(256, 1, rules).unwrap();

    let r1 = router.route("counter");
    assert_eq!(r1.slot, Some(99));
    assert_eq!(r1.owner_key.as_deref(), Some("counter"));

    let r2 = router.route("users.42.name");
    assert_eq!(r2.slot, Some(51));
    assert_eq!(r2.owner_key.as_deref(), Some("users"));

    let r3 = router.route("sessions.s1.user");
    assert_eq!(r3.slot, Some(140));
    assert_eq!(r3.owner_key.as_deref(), Some("sessions.s1"));

    let r4 = router.route("sessions.s2");
    assert_eq!(r4.slot, Some(165));
    assert_eq!(r4.owner_key.as_deref(), Some("sessions.s2"));

    // Filter/index/recursive-descent suffixes still route by leading simple keys.
    assert_eq!(router.route("sessions.s1.cart[0].qty").slot, Some(140));
    assert_eq!(router.route("users..name").slot, Some(51));
    assert_eq!(router.route("sessions.s1.*.id").slot, Some(140));

    // Paths above ownership root scatter (None).
    assert_eq!(router.route("sessions").slot, None);
    assert_eq!(router.route("sessions.*").slot, None);
    assert_eq!(router.route(".").slot, None);
    assert_eq!(router.route("").slot, None);
    assert_eq!(router.route("*").slot, None);

    // Longest-prefix rule wins over shorter rule.
    let mut nested_rules = BTreeMap::new();
    nested_rules.insert("tenants".to_owned(), 2);
    nested_rules.insert("tenants.sessions".to_owned(), 3);
    let nested = ShardRouter::new(256, 1, nested_rules).unwrap();
    assert_eq!(
        nested.route("tenants.acme").owner_key.as_deref(),
        Some("tenants.acme")
    );
    assert_eq!(nested.route("tenants.sessions").slot, None);
    assert_eq!(
        nested
            .route("tenants.sessions.s1.cart")
            .owner_key
            .as_deref(),
        Some("tenants.sessions.s1")
    );
}

#[test]
fn write_id_monotonicity_and_oldest_tracking() {
    let tracker = WriteIdTracker::new("sess-abc");

    let w1 = tracker.take();
    assert_eq!(w1.session, "sess-abc");
    assert_eq!(w1.number, 1);
    assert_eq!(w1.oldest, 1);

    let w2 = tracker.take();
    assert_eq!(w2.number, 2);
    assert_eq!(w2.oldest, 1);

    let w3 = tracker.take();
    assert_eq!(w3.number, 3);
    assert_eq!(w3.oldest, 1);
    assert_eq!(tracker.unanswered_count(), 3);

    // Answering #2 out of order keeps oldest at 1.
    tracker.answered(&w2);
    let w4 = tracker.take();
    assert_eq!(w4.number, 4);
    assert_eq!(w4.oldest, 1);

    // Answering #1 advances oldest past both 1 and 2 to 3.
    tracker.answered(&w1);
    let w5 = tracker.take();
    assert_eq!(w5.number, 5);
    assert_eq!(w5.oldest, 3);

    // Attaching writes [session, number, oldest] to opts["write_id"] without mutating source.
    let base_req = Request::new("set").with_path("k").with_value(42);
    let attached = w5.attach(&base_req);
    assert!(base_req.opts.is_none());
    let expected_wid = Value::Array(vec![Value::from("sess-abc"), Value::Int(5), Value::Int(3)]);
    assert_eq!(
        attached.opts.as_ref().and_then(|o: &Map| o.get("write_id")),
        Some(&expected_wid)
    );

    // Drain remaining unanswered writes.
    tracker.answered(&w3);
    tracker.answered(&w4);
    tracker.answered(&w5);
    assert_eq!(tracker.unanswered_count(), 0);

    let w6 = tracker.take();
    assert_eq!(w6.number, 6);
    assert_eq!(w6.oldest, 6);
}
