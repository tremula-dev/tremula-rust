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

#[cfg(feature = "serde")]
mod serde_tests {
    use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use tremula::cbor::{decode_value, encode_value};
    use tremula::{from_value, to_value, tremula_map, TremulaError, Value};

    mod raw_bytes {
        use std::fmt;

        use serde::de::{self, Visitor};
        use serde::{Deserializer, Serializer};

        pub fn serialize<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            serializer.serialize_bytes(bytes)
        }

        pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
        where
            D: Deserializer<'de>,
        {
            struct BytesVisitor;

            impl<'de> Visitor<'de> for BytesVisitor {
                type Value = Vec<u8>;

                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("a byte buffer or sequence of bytes")
                }

                fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E>
                where
                    E: de::Error,
                {
                    Ok(v.to_vec())
                }

                fn visit_byte_buf<E>(self, v: Vec<u8>) -> Result<Self::Value, E>
                where
                    E: de::Error,
                {
                    Ok(v)
                }

                fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
                where
                    A: de::SeqAccess<'de>,
                {
                    let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                    while let Some(b) = seq.next_element::<u8>()? {
                        out.push(b);
                    }
                    Ok(out)
                }
            }

            deserializer.deserialize_byte_buf(BytesVisitor)
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Primitives {
        b: bool,
        i_8: i8,
        i_16: i16,
        i_32: i32,
        i_64: i64,
        u_8: u8,
        u_16: u16,
        u_32: u32,
        u_64: u64,
        f_32: f32,
        f_64: f64,
        ch: char,
        s: String,
        unit: (),
    }

    #[test]
    fn serde_primitives_and_cbor_roundtrip() {
        let orig = Primitives {
            b: true,
            i_8: -128,
            i_16: -32_000,
            i_32: -1_000_000,
            i_64: i64::MIN,
            u_8: 255,
            u_16: 65_535,
            u_32: u32::MAX,
            u_64: i64::MAX as u64,
            f_32: 1.5,
            f_64: 123.456_789,
            ch: 'λ',
            s: "tremula".to_owned(),
            unit: (),
        };

        let val = to_value(&orig).unwrap();
        // Verify full wire CBOR round-trip too.
        let cbor = encode_value(&val);
        let decoded_val = decode_value(&cbor).unwrap();
        let roundtripped: Primitives = from_value(decoded_val).unwrap();
        assert_eq!(roundtripped, orig);

        // Int widens seamlessly into f64/f32, and Value::Time deserializes into String.
        assert_eq!(from_value::<f64>(Value::Int(42)).unwrap(), 42.0);
        assert_eq!(from_value::<f32>(Value::Int(-7)).unwrap(), -7.0);
        assert_eq!(
            from_value::<String>(Value::time("2026-01-02T03:04:05Z")).unwrap(),
            "2026-01-02T03:04:05Z"
        );
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct CartItem {
        sku: String,
        qty: u32,
        price_cents: i64,
    }

    fn default_role() -> String {
        "member".to_owned()
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct UserSession {
        #[serde(rename = "user_name")]
        user: String,
        #[serde(default)]
        views: i64,
        #[serde(default = "default_role")]
        role: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        nickname: Option<String>,
        cart: Vec<CartItem>,
        metadata: BTreeMap<String, String>,
    }

    #[test]
    fn serde_nested_structs_rename_default_and_options() {
        let session = UserSession {
            user: "alice".to_owned(),
            views: 3,
            role: "admin".to_owned(),
            nickname: None,
            cart: vec![
                CartItem {
                    sku: "KB-01".to_owned(),
                    qty: 1,
                    price_cents: 12_900,
                },
                CartItem {
                    sku: "MS-02".to_owned(),
                    qty: 2,
                    price_cents: 4_500,
                },
            ],
            metadata: BTreeMap::from([("region".to_owned(), "us-east".to_owned())]),
        };

        let val = to_value(&session).unwrap();
        let map = val.as_map().unwrap();
        assert_eq!(map.get("user_name"), Some(&Value::from("alice")));
        assert!(!map.contains_key("user"));
        assert!(!map.contains_key("nickname"));

        let decoded: UserSession = from_value(val).unwrap();
        assert_eq!(decoded, session);

        // Missing defaulted fields + explicit null for Option<T>.
        let sparse = Value::Map(tremula_map! {
            "user_name" => "bob",
            "nickname" => Value::Null,
            "cart" => Value::Array(vec![]),
            "metadata" => Value::Map(BTreeMap::new()),
        });
        let bob: UserSession = from_value(sparse).unwrap();
        assert_eq!(bob.user, "bob");
        assert_eq!(bob.views, 0);
        assert_eq!(bob.role, "member");
        assert_eq!(bob.nickname, None);
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    enum Event {
        Ping,
        Score(i64),
        Point(i32, i32),
        Resize { width: u32, height: u32 },
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    enum TaggedEvent {
        Created { id: u64 },
        Deleted { id: u64, reason: String },
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(untagged)]
    enum StringOrInt {
        Int(i64),
        Str(String),
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct NewtypeId(u64);

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct TuplePair(String, i32);

    #[test]
    fn serde_enums_newtypes_and_tuples() {
        for ev in [
            Event::Ping,
            Event::Score(99),
            Event::Point(-4, 12),
            Event::Resize {
                width: 1920,
                height: 1080,
            },
        ] {
            let val = to_value(&ev).unwrap();
            let back: Event = from_value(val).unwrap();
            assert_eq!(back, ev);
        }

        // Verify externally tagged shapes.
        assert_eq!(to_value(&Event::Ping).unwrap(), Value::from("Ping"));
        assert_eq!(
            to_value(&Event::Score(7)).unwrap(),
            Value::Map(tremula_map! { "Score" => 7 })
        );

        // Internally tagged enum.
        let tagged = TaggedEvent::Deleted {
            id: 42,
            reason: "expired".to_owned(),
        };
        let tagged_val = to_value(&tagged).unwrap();
        assert_eq!(
            tagged_val.as_map().unwrap().get("kind"),
            Some(&Value::from("deleted"))
        );
        assert_eq!(from_value::<TaggedEvent>(tagged_val).unwrap(), tagged);

        // Untagged enum.
        assert_eq!(
            from_value::<StringOrInt>(Value::Int(10)).unwrap(),
            StringOrInt::Int(10)
        );
        assert_eq!(
            from_value::<StringOrInt>(Value::from("hi")).unwrap(),
            StringOrInt::Str("hi".to_owned())
        );

        // Newtype struct, tuple struct, and plain tuple.
        let id = NewtypeId(1234);
        assert_eq!(to_value(&id).unwrap(), Value::Int(1234));
        assert_eq!(from_value::<NewtypeId>(Value::Int(1234)).unwrap(), id);

        let pair = TuplePair("x".to_owned(), -5);
        let pair_val = to_value(&pair).unwrap();
        assert_eq!(from_value::<TuplePair>(pair_val).unwrap(), pair);

        let tup = ("a".to_owned(), 1i32, true);
        let tup_val = to_value(&tup).unwrap();
        assert_eq!(from_value::<(String, i32, bool)>(tup_val).unwrap(), tup);
    }

    #[test]
    fn serde_maps_and_sets_from_set_or_array() {
        // HashMap<String, i32> & BTreeMap<i32, String> (integer keys)
        let mut hmap = HashMap::new();
        hmap.insert("one".to_owned(), 1);
        hmap.insert("two".to_owned(), 2);
        let hmap_val = to_value(&hmap).unwrap();
        assert_eq!(from_value::<HashMap<String, i32>>(hmap_val).unwrap(), hmap);

        let imap = BTreeMap::from([(10i32, "ten".to_owned()), (20, "twenty".to_owned())]);
        let imap_val = to_value(&imap).unwrap();
        assert_eq!(from_value::<BTreeMap<i32, String>>(imap_val).unwrap(), imap);

        // HashSet and BTreeSet deserialize seamlessly from BOTH Value::Set (Tag 258) and Value::Array!
        let tag_set = Value::Set(vec![Value::from("rust"), Value::from("cbor")]);
        let as_hash: HashSet<String> = from_value(tag_set.clone()).unwrap();
        let as_btree: BTreeSet<String> = from_value(tag_set.clone()).unwrap();
        let as_vec: Vec<String> = from_value(tag_set).unwrap();
        assert_eq!(
            as_hash,
            HashSet::from(["rust".to_owned(), "cbor".to_owned()])
        );
        assert_eq!(
            as_btree,
            BTreeSet::from(["rust".to_owned(), "cbor".to_owned()])
        );
        assert_eq!(as_vec, vec!["rust".to_owned(), "cbor".to_owned()]);

        // Serializing BTreeSet -> Value::Array -> BTreeSet / HashSet round-trip.
        let arr_val = to_value(&as_btree).unwrap();
        assert!(matches!(arr_val, Value::Array(_)));
        assert_eq!(from_value::<BTreeSet<String>>(arr_val).unwrap(), as_btree);
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct BinaryDoc {
        #[serde(with = "raw_bytes")]
        blob: Vec<u8>,
        plain: Vec<u8>,
    }

    #[test]
    fn serde_bytes_and_vec_u8() {
        let doc = BinaryDoc {
            blob: vec![0xde, 0xad, 0xbe, 0xef],
            plain: vec![1, 2, 3, 4],
        };
        let val = to_value(&doc).unwrap();
        let map = val.as_map().unwrap();
        assert_eq!(
            map.get("blob"),
            Some(&Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]))
        );
        assert_eq!(
            map.get("plain"),
            Some(&Value::Array(vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(3),
                Value::Int(4),
            ]))
        );

        let decoded: BinaryDoc = from_value(val).unwrap();
        assert_eq!(decoded, doc);

        // Plain Vec<u8> also seamlessly deserializes directly from Value::Bytes!
        let from_raw: Vec<u8> = from_value(Value::Bytes(vec![9, 8, 7])).unwrap();
        assert_eq!(from_raw, vec![9, 8, 7]);

        // And serde_bytes-style deserialize_byte_buf also accepts Value::Array of u8 ints!
        let array_doc = Value::Map(tremula_map! {
            "blob" => Value::Array(vec![Value::Int(0x0a), Value::Int(0x0b)]),
            "plain" => Value::Bytes(vec![0x0c, 0x0d]),
        });
        let cross: BinaryDoc = from_value(array_doc).unwrap();
        assert_eq!(cross.blob, vec![0x0a, 0x0b]);
        assert_eq!(cross.plain, vec![0x0c, 0x0d]);
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Envelope {
        id: String,
        payload: Value,
    }

    #[test]
    fn serde_value_serialize_and_deserialize() {
        let original = Value::Map(tremula_map! {
            "null" => Value::Null,
            "bool" => true,
            "int" => -42i64,
            "float" => 2.5f64,
            "str" => "hello",
            "bytes" => Value::Bytes(vec![1, 2, 3]),
            "arr" => Value::Array(vec![Value::Int(1), Value::from("two")]),
        });

        let reserialized = to_value(&original).unwrap();
        assert_eq!(reserialized, original);
        let redeserialized: Value = from_value(reserialized).unwrap();
        assert_eq!(redeserialized, original);

        let env = Envelope {
            id: "e1".to_owned(),
            payload: original,
        };
        let env_val = to_value(&env).unwrap();
        let env_back: Envelope = from_value(env_val).unwrap();
        assert_eq!(env_back, env);
    }

    #[test]
    fn serde_error_reporting() {
        // Missing required field
        let missing = Value::Map(tremula_map! { "sku" => "X1", "qty" => 1 });
        let err = from_value::<CartItem>(missing).unwrap_err();
        assert!(matches!(err, TremulaError::Serde(_)));
        assert!(err.to_string().contains("price_cents"));

        // Type mismatch
        let wrong_type = Value::Map(tremula_map! {
            "sku" => "X1",
            "qty" => "not-a-number",
            "price_cents" => 100,
        });
        let err = from_value::<CartItem>(wrong_type).unwrap_err();
        assert!(matches!(err, TremulaError::Serde(_)));

        // Integer overflow on serialize (u64 > i64::MAX) and deserialize (negative -> u32, >255 -> u8)
        let err = to_value(&u64::MAX).unwrap_err();
        assert!(matches!(err, TremulaError::Serde(_)));
        let err = from_value::<u32>(Value::Int(-1)).unwrap_err();
        assert!(matches!(err, TremulaError::Serde(_)));
        let err = from_value::<u8>(Value::Int(300)).unwrap_err();
        assert!(matches!(err, TremulaError::Serde(_)));

        // Extra trailing elements in tuple
        let err = from_value::<(i32, i32)>(Value::Array(vec![
            Value::Int(1),
            Value::Int(2),
            Value::Int(3),
        ]))
        .unwrap_err();
        assert!(matches!(err, TremulaError::Serde(_)));

        // Non-scalar map key rejected cleanly
        let mut bad_map = BTreeMap::new();
        bad_map.insert(vec![1, 2], "val");
        let err = to_value(&bad_map).unwrap_err();
        assert!(matches!(err, TremulaError::Serde(_)));

        // Empty or multi-entry map for externally tagged enum
        assert!(matches!(
            from_value::<Event>(Value::Map(BTreeMap::new())),
            Err(TremulaError::Serde(_))
        ));
        assert!(matches!(
            from_value::<Event>(Value::Map(
                tremula_map! { "Score" => 1, "Ping" => Value::Null }
            )),
            Err(TremulaError::Serde(_))
        ));

        // Custom Serialize error propagation
        struct FailingSer;
        impl Serialize for FailingSer {
            fn serialize<S: Serializer>(&self, _s: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("boom"))
            }
        }
        let err = to_value(&FailingSer).unwrap_err();
        assert!(matches!(err, TremulaError::Serde(ref m) if m == "boom"));

        // Custom Deserialize error propagation
        #[derive(Debug)]
        struct FailingDe;
        impl<'de> Deserialize<'de> for FailingDe {
            fn deserialize<D: Deserializer<'de>>(_d: D) -> Result<Self, D::Error> {
                Err(serde::de::Error::custom("kaboom"))
            }
        }
        let err = from_value::<FailingDe>(Value::Null).unwrap_err();
        assert!(matches!(err, TremulaError::Serde(ref m) if m == "kaboom"));
    }
}
