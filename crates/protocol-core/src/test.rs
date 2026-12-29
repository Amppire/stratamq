#[cfg(test)]
mod tests {
    use crate::{
        Capabilities, CodecLimits, DEFAULT_MAX_FRAME_BYTES, DemandError, DemandLimits,
        DemandMessage, DemandTracker, FRAME_HEADER_LEN, Frame, FrameCodec, FrameFlags, FrameHeader,
        HelloMessage, MAX_CLIENT_ID_LEN, Opcode, PROTOCOL_VERSION_DRAFT0, ProtocolError,
        ServerHandshakeConfig, WelcomeMessage, WindowUpdateMessage, decode_hello_frame,
        handle_hello_frame, negotiate,
    };
    use bytes::{BufMut, Bytes, BytesMut};
    use strata_types::SessionId;
    use tokio_util::codec::{Decoder, Encoder};

    // -------------------------------------------------------------------------
    // Opcode tests
    // -------------------------------------------------------------------------

    #[test]
    fn opcode_known_and_unknown_mappings() {
        assert_eq!(Opcode::from(0x0004), Opcode::Ping);
        assert_eq!(u16::from(Opcode::Ping), 0x0004);

        // New Draft 0 registry opcodes
        for (raw, expected) in [
            (0x0300, Opcode::CreateReplay),
            (0x0310, Opcode::BeginOperation),
            (0x0311, Opcode::CommitOperation),
            (0x03F0, Opcode::Hint),
        ] {
            assert_eq!(Opcode::from(raw), expected);
            assert_eq!(u16::from(expected), raw);
        }

        // Unmapped values (e.g. 0x0005, 0x9999) decode to Unknown(raw) and round-trip
        assert_eq!(Opcode::from(0x0005), Opcode::Unknown(0x0005));
        assert_eq!(u16::from(Opcode::Unknown(0x0005)), 0x0005);
        assert_eq!(Opcode::from(0x9999), Opcode::Unknown(0x9999));
        assert_eq!(u16::from(Opcode::Unknown(0x9999)), 0x9999);
    }

    // -------------------------------------------------------------------------
    // FrameHeader tests
    // -------------------------------------------------------------------------

    #[test]
    fn frame_header_truncated_inputs_error_without_panic() {
        let valid = [0u8; FRAME_HEADER_LEN];
        for len in 0..FRAME_HEADER_LEN {
            let err = FrameHeader::decode(&valid[..len]).unwrap_err();
            assert!(
                matches!(err, ProtocolError::MalformedPayload(_)),
                "expected MalformedPayload for length {len}, got {err:?}"
            );
        }
    }

    #[test]
    fn frame_header_roundtrip_with_nonzero_fields() {
        let header = FrameHeader {
            version: PROTOCOL_VERSION_DRAFT0,
            flags: FrameFlags::COMPRESSED | FrameFlags::FIN,
            opcode: Opcode::PublishBatch,
            stream_id: 0xDEAD_BEEF,
            request_id: 0x0123_4567_89AB_CDEF,
            payload_len: 4096,
        };

        let mut buf = BytesMut::new();
        header.encode(&mut buf);
        assert_eq!(buf.len(), FRAME_HEADER_LEN);

        let decoded = FrameHeader::decode(&buf).expect("header decode should succeed");
        assert_eq!(decoded, header);
    }

    #[test]
    fn frame_header_accepts_unknown_opcode_as_passthrough() {
        let mut raw = [0u8; FRAME_HEADER_LEN];
        raw[0] = PROTOCOL_VERSION_DRAFT0;
        raw[1] = FrameFlags::empty().bits();
        raw[2..4].copy_from_slice(&0x0005u16.to_be_bytes());
        raw[4..8].copy_from_slice(&7u32.to_be_bytes());
        raw[8..16].copy_from_slice(&99u64.to_be_bytes());
        raw[16..20].copy_from_slice(&12u32.to_be_bytes());

        let decoded = FrameHeader::decode(&raw).expect("unknown opcode should pass through");
        assert_eq!(decoded.opcode, Opcode::Unknown(0x0005));
        assert_eq!(decoded.stream_id, 7);
        assert_eq!(decoded.request_id, 99);
        assert_eq!(decoded.payload_len, 12);
    }

    #[test]
    fn frame_header_rejects_unknown_flags() {
        let mut raw = [0u8; FRAME_HEADER_LEN];
        raw[0] = PROTOCOL_VERSION_DRAFT0;
        raw[1] = 0x80; // Undefined high bit
        raw[2..4].copy_from_slice(&u16::from(Opcode::Ping).to_be_bytes());

        let err = FrameHeader::decode(&raw).unwrap_err();
        assert!(matches!(err, ProtocolError::MalformedPayload(_)));
    }

    #[test]
    fn frame_header_rejects_nonzero_reserved_bytes() {
        let mut raw = [0u8; FRAME_HEADER_LEN];
        raw[0] = PROTOCOL_VERSION_DRAFT0;
        raw[2..4].copy_from_slice(&u16::from(Opcode::Ping).to_be_bytes());
        raw[20..24].copy_from_slice(&1u32.to_be_bytes());

        let err = FrameHeader::decode(&raw).unwrap_err();
        assert!(matches!(err, ProtocolError::MalformedPayload(_)));
    }

    #[test]
    fn frame_header_rejects_invalid_version() {
        let mut raw = [0u8; FRAME_HEADER_LEN];
        raw[0] = 0x01;
        raw[2..4].copy_from_slice(&u16::from(Opcode::Hello).to_be_bytes());

        let err = FrameHeader::decode(&raw).unwrap_err();
        assert_eq!(
            err,
            ProtocolError::InvalidVersion {
                expected: PROTOCOL_VERSION_DRAFT0,
                actual: 0x01
            }
        );
    }

    // -------------------------------------------------------------------------
    // FrameCodec tests
    // -------------------------------------------------------------------------

    fn make_frame(opcode: Opcode, stream_id: u32, request_id: u64, payload: &[u8]) -> Frame {
        Frame {
            header: FrameHeader {
                version: PROTOCOL_VERSION_DRAFT0,
                flags: FrameFlags::empty(),
                opcode,
                stream_id,
                request_id,
                payload_len: payload.len() as u32,
            },
            payload: Bytes::copy_from_slice(payload),
        }
    }

    #[test]
    fn codec_partial_header_waits() {
        let mut codec = FrameCodec::new(CodecLimits::default());
        let mut encoded = BytesMut::new();
        let frame = make_frame(Opcode::Ping, 1, 10, b"hello");
        codec.encode(frame, &mut encoded).unwrap();

        let mut partial = encoded.split_to(FRAME_HEADER_LEN / 2);
        assert_eq!(codec.decode(&mut partial).unwrap(), None);
        assert_eq!(partial.len(), FRAME_HEADER_LEN / 2);
    }

    #[test]
    fn codec_header_plus_partial_payload_waits_then_completes() {
        let mut codec = FrameCodec::new(CodecLimits::default());
        let frame = make_frame(Opcode::Publish, 2, 42, b"0123456789");

        let mut wire = BytesMut::new();
        codec.encode(frame.clone(), &mut wire).unwrap();

        // Feed full header + half payload
        let mut buf = wire.split_to(FRAME_HEADER_LEN + 5);
        assert_eq!(codec.decode(&mut buf).unwrap(), None);

        // Feed remaining payload
        buf.extend_from_slice(&wire);
        let decoded = codec
            .decode(&mut buf)
            .unwrap()
            .expect("full frame should decode");
        assert_eq!(decoded, frame);
        assert!(buf.is_empty());
    }

    #[test]
    fn codec_two_frames_glued_together_decode_both() {
        let mut codec = FrameCodec::new(CodecLimits::default());
        let f1 = make_frame(Opcode::Hello, 0, 1, b"first");
        let f2 = make_frame(Opcode::Demand, 3, 2, b"second-payload");

        let mut buf = BytesMut::new();
        codec.encode(f1.clone(), &mut buf).unwrap();
        codec.encode(f2.clone(), &mut buf).unwrap();

        assert_eq!(codec.decode(&mut buf).unwrap(), Some(f1));
        assert_eq!(codec.decode(&mut buf).unwrap(), Some(f2));
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        assert!(buf.is_empty());
    }

    #[test]
    fn codec_oversized_header_rejected_immediately() {
        let mut codec = FrameCodec::new(CodecLimits {
            max_recv_frame_bytes: 1024,
            max_send_frame_bytes: 1024,
        });

        let header = FrameHeader {
            version: PROTOCOL_VERSION_DRAFT0,
            flags: FrameFlags::empty(),
            opcode: Opcode::PublishBatch,
            stream_id: 1,
            request_id: 1,
            payload_len: 2048,
        };
        let mut buf = BytesMut::new();
        header.encode(&mut buf); // Note: no payload bytes provided at all

        let err = codec.decode(&mut buf).unwrap_err();
        assert_eq!(
            err,
            ProtocolError::FrameTooLarge {
                size: 2048,
                max: 1024
            }
        );
    }

    #[test]
    fn codec_encode_decode_roundtrip() {
        let mut codec = FrameCodec::new(CodecLimits::default());
        let frame = Frame {
            header: FrameHeader {
                version: PROTOCOL_VERSION_DRAFT0,
                flags: FrameFlags::COMPRESSED | FrameFlags::ERROR,
                opcode: Opcode::DeliverBatch,
                stream_id: 99,
                request_id: 123456,
                payload_len: 11,
            },
            payload: Bytes::from_static(b"batch-bytes"),
        };

        let mut buf = BytesMut::new();
        codec.encode(frame.clone(), &mut buf).unwrap();
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded, frame);
    }

    #[test]
    fn codec_encode_mismatched_length_rejected() {
        let mut codec = FrameCodec::new(CodecLimits::default());
        let bad_frame = Frame {
            header: FrameHeader {
                version: PROTOCOL_VERSION_DRAFT0,
                flags: FrameFlags::empty(),
                opcode: Opcode::Publish,
                stream_id: 1,
                request_id: 1,
                payload_len: 100, // Mismatch: payload is only 5 bytes
            },
            payload: Bytes::from_static(b"short"),
        };

        let mut dst = BytesMut::new();
        let err = codec.encode(bad_frame, &mut dst).unwrap_err();
        assert!(matches!(err, ProtocolError::MalformedPayload(_)));
        assert!(dst.is_empty());
    }

    #[test]
    fn codec_enforces_independent_send_and_recv_limits() {
        let mut codec = FrameCodec::new(CodecLimits {
            max_recv_frame_bytes: 1024,
            max_send_frame_bytes: 16,
        });

        // Outbound frame of 32 bytes exceeds peer's advertised send limit (16)
        let outbound = make_frame(Opcode::Publish, 1, 1, &[0xAB; 32]);
        let mut dst = BytesMut::new();
        assert_eq!(
            codec.encode(outbound.clone(), &mut dst).unwrap_err(),
            ProtocolError::FrameTooLarge { size: 32, max: 16 }
        );

        // Inbound frame of 32 bytes is allowed under our recv limit (1024)
        let mut peer_codec = FrameCodec::new(CodecLimits {
            max_recv_frame_bytes: 1024,
            max_send_frame_bytes: 1024,
        });
        let mut wire = BytesMut::new();
        peer_codec.encode(outbound.clone(), &mut wire).unwrap();
        assert_eq!(codec.decode(&mut wire).unwrap(), Some(outbound.clone()));

        // Updating peer limit allows outbound frame
        codec.set_max_send_frame_bytes(64);
        assert!(codec.encode(outbound, &mut dst).is_ok());
    }

    #[test]
    fn codec_and_header_random_garbage_never_panics() {
        let mut codec = FrameCodec::new(CodecLimits {
            max_recv_frame_bytes: 4096,
            max_send_frame_bytes: 4096,
        });

        // Deterministic PRNG (xorshift64) to exercise arbitrary inputs without external crates
        let mut seed: u64 = 0x5EED_CAFE_BABE_1234;
        let mut next_byte = || -> u8 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed & 0xFF) as u8
        };

        for iter in 0..500 {
            let len = (iter % 96) + 1;
            let raw: Vec<u8> = (0..len).map(|_| next_byte()).collect();
            let _ = FrameHeader::decode(&raw);

            let mut buf = BytesMut::from(raw.as_slice());
            let _ = codec.decode(&mut buf);
        }
    }

    #[test]
    fn codec_decode_eof_handles_empty_complete_and_truncated() {
        let mut codec = FrameCodec::new(CodecLimits::default());

        // Empty EOF returns Ok(None)
        let mut empty = BytesMut::new();
        assert_eq!(codec.decode_eof(&mut empty).unwrap(), None);

        // Complete frame at EOF decodes normally, followed by Ok(None)
        let frame = make_frame(Opcode::Ping, 1, 7, b"pong");
        let mut wire = BytesMut::new();
        codec.encode(frame.clone(), &mut wire).unwrap();
        assert_eq!(codec.decode_eof(&mut wire).unwrap(), Some(frame));
        assert_eq!(codec.decode_eof(&mut wire).unwrap(), None);

        // 1-byte truncated header at EOF returns structured MalformedPayload (not Io)
        let mut one_byte = BytesMut::from(&[0x00u8][..]);
        assert!(matches!(
            codec.decode_eof(&mut one_byte).unwrap_err(),
            ProtocolError::MalformedPayload(_)
        ));

        // Valid header with missing payload byte at EOF returns structured MalformedPayload
        let mut partial_payload = BytesMut::new();
        let frame = make_frame(Opcode::Publish, 2, 9, b"abcd");
        codec.encode(frame, &mut partial_payload).unwrap();
        partial_payload.truncate(partial_payload.len() - 1);
        assert!(matches!(
            codec.decode_eof(&mut partial_payload).unwrap_err(),
            ProtocolError::MalformedPayload(_)
        ));
    }

    // -------------------------------------------------------------------------
    // Message tests (Hello, Welcome, Demand, WindowUpdate)
    // -------------------------------------------------------------------------

    #[test]
    fn hello_message_roundtrip_and_edge_cases() {
        // Normal round-trip
        let hello = HelloMessage {
            version: 0,
            compression: 1,
            client_id: "worker-alpha".into(),
            capabilities: Capabilities::BATCH_PUBLISH | Capabilities::DEMAND_WINDOW,
        };
        let mut buf = BytesMut::new();
        hello.encode(&mut buf).unwrap();
        let mut bytes = buf.freeze();
        assert_eq!(HelloMessage::decode(&mut bytes).unwrap(), hello);

        // Exact 256-byte client_id succeeds
        let max_id_hello = HelloMessage {
            version: 0,
            compression: 0,
            client_id: "a".repeat(MAX_CLIENT_ID_LEN),
            capabilities: Capabilities::empty(),
        };
        let mut buf = BytesMut::new();
        max_id_hello.encode(&mut buf).unwrap();
        let mut bytes = buf.freeze();
        assert_eq!(HelloMessage::decode(&mut bytes).unwrap(), max_id_hello);

        // 257-byte client_id rejected on encode
        let too_long = HelloMessage {
            version: 0,
            compression: 0,
            client_id: "a".repeat(MAX_CLIENT_ID_LEN + 1),
            capabilities: Capabilities::empty(),
        };
        let mut buf = BytesMut::new();
        assert_eq!(
            too_long.encode(&mut buf).unwrap_err(),
            ProtocolError::ClientIdTooLong {
                len: MAX_CLIENT_ID_LEN + 1,
                max: MAX_CLIENT_ID_LEN
            }
        );

        // 257-byte client_id rejected on decode
        let mut wire = BytesMut::new();
        wire.put_u8(0);
        wire.put_u8(0);
        wire.put_u16((MAX_CLIENT_ID_LEN + 1) as u16);
        wire.put_slice(&vec![b'a'; MAX_CLIENT_ID_LEN + 1]);
        wire.put_u64(0);
        let mut bytes = wire.freeze();
        assert_eq!(
            HelloMessage::decode(&mut bytes).unwrap_err(),
            ProtocolError::ClientIdTooLong {
                len: MAX_CLIENT_ID_LEN + 1,
                max: MAX_CLIENT_ID_LEN
            }
        );

        // Invalid UTF-8 rejected on decode
        let mut invalid_utf8 = BytesMut::new();
        invalid_utf8.put_u8(0);
        invalid_utf8.put_u8(0);
        invalid_utf8.put_u16(3);
        invalid_utf8.put_slice(&[0xFF, 0xFE, 0xFD]);
        invalid_utf8.put_u64(0);
        let mut bytes = invalid_utf8.freeze();
        assert!(matches!(
            HelloMessage::decode(&mut bytes).unwrap_err(),
            ProtocolError::MalformedPayload(_)
        ));

        // Truncated header (< 4 bytes) and truncated body rejected
        let mut short = Bytes::from_static(&[0, 0, 0]);
        assert!(matches!(
            HelloMessage::decode(&mut short).unwrap_err(),
            ProtocolError::MalformedPayload(_)
        ));

        let mut trunc_body = BytesMut::new();
        trunc_body.put_u8(0);
        trunc_body.put_u8(0);
        trunc_body.put_u16(5);
        trunc_body.put_slice(b"abc"); // missing 2 id bytes + 8 cap bytes
        let mut bytes = trunc_body.freeze();
        assert!(matches!(
            HelloMessage::decode(&mut bytes).unwrap_err(),
            ProtocolError::MalformedPayload(_)
        ));
    }

    #[test]
    fn welcome_message_roundtrip_preserves_session_id_and_demand_limits() {
        let session_id = SessionId::new();
        let welcome = WelcomeMessage {
            version: 0,
            session_id,
            capabilities: Capabilities::BATCH_PUBLISH | Capabilities::WORK_LEASES,
            max_frame_bytes: 4 * 1024 * 1024,
            max_batch_records: 5000,
            demand_limits: DemandLimits {
                max_demand_records: 2500,
                max_demand_bytes: 16 * 1024 * 1024,
            },
            heartbeat_interval: 15000,
        };

        let mut buf = BytesMut::new();
        welcome.encode(&mut buf);
        assert_eq!(buf.len(), WelcomeMessage::ENCODED_LEN);

        let mut bytes = buf.freeze();
        let decoded = WelcomeMessage::decode(&mut bytes).expect("decode should succeed");
        assert_eq!(decoded, welcome);

        // Non-zero reserved padding rejected
        let mut bad = BytesMut::new();
        welcome.encode(&mut bad);
        bad[1] = 0x01;
        let mut bytes = bad.freeze();
        assert!(matches!(
            WelcomeMessage::decode(&mut bytes).unwrap_err(),
            ProtocolError::MalformedPayload(_)
        ));
    }

    #[test]
    fn demand_and_window_update_roundtrip() {
        let demand = DemandMessage {
            max_records: 500,
            max_bytes: 1024 * 1024,
            wait_ms: 2500,
            continuous: true,
        };
        let mut buf = BytesMut::new();
        demand.encode(&mut buf);
        assert_eq!(buf.len(), 16);

        let mut bytes = buf.freeze();
        assert_eq!(DemandMessage::decode(&mut bytes).unwrap(), demand);

        // Non-zero reserved bytes rejected
        let mut bad = BytesMut::new();
        demand.encode(&mut bad);
        bad[15] = 0xFF;
        let mut bytes = bad.freeze();
        assert!(matches!(
            DemandMessage::decode(&mut bytes).unwrap_err(),
            ProtocolError::MalformedPayload(_)
        ));

        // Non-canonical continuous byte (e.g. 2) rejected
        let mut bad_continuous = BytesMut::new();
        demand.encode(&mut bad_continuous);
        bad_continuous[12] = 2;
        let mut bytes = bad_continuous.freeze();
        assert!(matches!(
            DemandMessage::decode(&mut bytes).unwrap_err(),
            ProtocolError::MalformedPayload(_)
        ));

        // WindowUpdate round-trip
        let update = WindowUpdateMessage {
            additional_records: 128,
            additional_bytes: 65_536,
        };
        let mut buf = BytesMut::new();
        update.encode(&mut buf);
        assert_eq!(buf.len(), 8);

        let mut bytes = buf.freeze();
        assert_eq!(WindowUpdateMessage::decode(&mut bytes).unwrap(), update);

        // Truncated WindowUpdate rejected
        let mut short = Bytes::from_static(&[0; 7]);
        assert!(matches!(
            WindowUpdateMessage::decode(&mut short).unwrap_err(),
            ProtocolError::MalformedPayload(_)
        ));
    }

    // -------------------------------------------------------------------------
    // DemandTracker tests
    // -------------------------------------------------------------------------

    #[test]
    fn credit_exhaustion_halts_delivery() {
        let mut tracker = DemandTracker::new(DemandLimits::default());
        let demand = DemandMessage {
            max_records: 10,
            max_bytes: 1000,
            wait_ms: 5000,
            continuous: true,
        };
        tracker.grant(demand, 1000);

        assert!(tracker.can_deliver(1500));
        tracker
            .deduct(10, 500, 1500)
            .expect("deduct should succeed");

        // Zero records remaining -> delivery must halt
        assert_eq!(tracker.remaining_records(), 0);
        assert!(!tracker.can_deliver(1600));

        // Replenish records -> delivery resumes
        tracker
            .replenish(5, 0, 1600)
            .expect("replenish should succeed");
        assert!(tracker.can_deliver(1600));
    }

    #[test]
    fn over_deduction_returns_error() {
        let mut tracker = DemandTracker::new(DemandLimits::default());
        tracker.grant(
            DemandMessage {
                max_records: 5,
                max_bytes: 500,
                wait_ms: 0,
                continuous: false,
            },
            1000,
        );

        let err = tracker.deduct(6, 100, 1000).unwrap_err();
        assert!(matches!(err, DemandError::CreditExceeded { .. }));
    }

    #[test]
    fn replenish_before_grant_is_rejected() {
        let mut tracker = DemandTracker::new(DemandLimits::default());
        assert!(!tracker.is_window_open());
        assert!(!tracker.can_deliver(1000));
        assert_eq!(
            tracker.replenish(10, 1024, 1000).unwrap_err(),
            DemandError::WindowNotOpen
        );
        assert!(!tracker.can_deliver(1000));
    }

    #[test]
    fn expired_window_rejects_replenish_and_deduct() {
        let mut tracker = DemandTracker::new(DemandLimits::default());
        tracker.grant(
            DemandMessage {
                max_records: 10,
                max_bytes: 4096,
                wait_ms: 500,
                continuous: true,
            },
            1000,
        );
        assert!(tracker.can_deliver(1499));
        assert!(!tracker.can_deliver(1500));
        assert_eq!(
            tracker.replenish(5, 512, 1500).unwrap_err(),
            DemandError::WindowExpired { deadline: 1500 }
        );
        assert_eq!(
            tracker.deduct(1, 100, 1500).unwrap_err(),
            DemandError::WindowExpired { deadline: 1500 }
        );
    }

    #[test]
    fn oversized_single_record_makes_forward_progress_then_halts() {
        let mut tracker = DemandTracker::new(DemandLimits::default());
        tracker.grant(
            DemandMessage {
                max_records: 10,
                max_bytes: 1000,
                wait_ms: 0,
                continuous: true,
            },
            1000,
        );

        // Fresh window allows 1 oversized record (2000 > 1000) to avoid permanent stall
        assert!(tracker.can_deliver_batch(1000, 1, 2000));
        assert!(!tracker.can_deliver_batch(1000, 2, 2000));
        tracker.deduct(1, 2000, 1000).unwrap();

        // Remaining bytes saturated to 0 -> halts until replenished
        assert_eq!(tracker.remaining_records(), 9);
        assert_eq!(tracker.remaining_bytes(), 0);
        assert!(!tracker.can_deliver(1000));

        // Replenish with 1000 bytes -> resets delivered_since_credit so next oversized record can proceed
        tracker.replenish(0, 1000, 1000).unwrap();
        assert!(tracker.can_deliver_batch(1000, 1, 2000));

        // Mid-window after a normal delivery, an oversized record does NOT overshoot
        tracker.deduct(1, 500, 1000).unwrap();
        assert_eq!(tracker.remaining_bytes(), 500);
        assert!(!tracker.can_deliver_batch(1000, 1, 2000));
        assert!(matches!(
            tracker.deduct(1, 2000, 1000).unwrap_err(),
            DemandError::CreditExceeded { .. }
        ));
    }

    #[test]
    fn saturating_replenishment_respects_limits() {
        let limits = DemandLimits {
            max_demand_records: 1000,
            max_demand_bytes: 50_000,
        };
        let mut tracker = DemandTracker::new(limits);
        tracker.grant(
            DemandMessage {
                max_records: 1,
                max_bytes: 1,
                wait_ms: 0,
                continuous: true,
            },
            1000,
        );
        // Malicious client tries integer overflow (u32::MAX)
        tracker
            .replenish(u32::MAX, u32::MAX, 1000)
            .expect("replenish on open window should succeed");

        assert_eq!(tracker.remaining_records(), 1000);
        assert_eq!(tracker.remaining_bytes(), 50_000);
    }

    // -------------------------------------------------------------------------
    // Handshake tests
    // -------------------------------------------------------------------------

    #[test]
    fn handshake_rejects_non_hello_first_frame() {
        let unknown_frame = make_frame(Opcode::Unknown(0x0005), 0, 1, &[]);
        assert_eq!(
            decode_hello_frame(&unknown_frame).unwrap_err(),
            ProtocolError::InvalidOpcode { opcode: 0x0005 }
        );

        let ping_frame = make_frame(Opcode::Ping, 0, 1, &[]);
        assert_eq!(
            decode_hello_frame(&ping_frame).unwrap_err(),
            ProtocolError::InvalidOpcode { opcode: 0x0004 }
        );
    }

    #[test]
    fn capability_negotiation_masks_unsupported_bits() {
        let config = ServerHandshakeConfig {
            version: 0,
            capabilities: Capabilities::BATCH_PUBLISH | Capabilities::DEMAND_WINDOW,
            ..Default::default()
        };

        let requested = Capabilities::BATCH_PUBLISH | Capabilities::ATOMIC_OPS;
        let hello = HelloMessage {
            version: 0,
            compression: 0,
            client_id: "test-worker".into(),
            capabilities: requested,
        };

        let welcome = negotiate(&hello, &config).expect("handshake should succeed");
        assert_eq!(welcome.capabilities, Capabilities::BATCH_PUBLISH);
        assert_eq!(welcome.demand_limits, config.demand_limits);
    }

    #[test]
    fn invalid_version_rejected_with_goaway_frame() {
        let config = ServerHandshakeConfig::default();
        let hello = HelloMessage {
            version: 0x05, // Different from Draft 0
            compression: 0,
            client_id: "legacy-client".into(),
            capabilities: Capabilities::all(),
        };

        let err = negotiate(&hello, &config).unwrap_err();
        assert_eq!(
            err,
            ProtocolError::InvalidVersion {
                expected: 0,
                actual: 5
            }
        );

        let mut payload = BytesMut::new();
        hello.encode(&mut payload).unwrap();
        let hello_frame = make_frame(Opcode::Hello, 0, 42, &payload);

        let (err, goaway) = handle_hello_frame(&hello_frame, &config).unwrap_err();
        assert_eq!(
            err,
            ProtocolError::InvalidVersion {
                expected: 0,
                actual: 5
            }
        );
        assert_eq!(goaway.header.opcode, Opcode::Goaway);
        assert_eq!(u16::from(goaway.header.opcode), 0x7FFF);
        assert_eq!(goaway.header.stream_id, 0);
        assert_eq!(goaway.header.request_id, 42);
        assert_eq!(goaway.header.flags, FrameFlags::ERROR | FrameFlags::FIN);
        assert_eq!(goaway.header.payload_len as usize, goaway.payload.len());

        // Valid HELLO frame produces a WELCOME frame and codec_limits stays aligned
        let custom_config = ServerHandshakeConfig {
            max_frame_bytes: 2 * 1024 * 1024,
            ..Default::default()
        };
        assert_eq!(
            custom_config.codec_limits().max_recv_frame_bytes,
            custom_config.max_frame_bytes
        );
        let valid_hello = HelloMessage {
            version: 0,
            compression: 0,
            client_id: "ok-client".into(),
            capabilities: Capabilities::BATCH_PUBLISH,
        };
        let mut valid_payload = BytesMut::new();
        valid_hello.encode(&mut valid_payload).unwrap();
        let valid_frame = make_frame(Opcode::Hello, 0, 7, &valid_payload);
        let welcome_frame = handle_hello_frame(&valid_frame, &custom_config).unwrap();
        assert_eq!(welcome_frame.header.opcode, Opcode::Welcome);
        assert_eq!(welcome_frame.header.request_id, 7);
        let mut welcome_bytes = welcome_frame.payload.clone();
        let decoded_welcome = WelcomeMessage::decode(&mut welcome_bytes).unwrap();
        assert_eq!(
            decoded_welcome.max_frame_bytes,
            custom_config.max_frame_bytes
        );
    }

    #[test]
    fn handshake_goaway_bounded_and_welcome_encodable_with_small_inbound_cap() {
        // Invalid UTF-8 HELLO under a 64-byte cap produces a bounded UTF-8 GOAWAY that encodes cleanly
        let small_config = ServerHandshakeConfig {
            max_frame_bytes: 64,
            ..Default::default()
        };
        let mut invalid_hello = BytesMut::new();
        invalid_hello.put_u8(0);
        invalid_hello.put_u8(0);
        invalid_hello.put_u16(1);
        invalid_hello.put_u8(0xFF); // invalid UTF-8
        invalid_hello.put_u64(0);
        let hello_frame = make_frame(Opcode::Hello, 0, 11, &invalid_hello);

        let (err, goaway) = handle_hello_frame(&hello_frame, &small_config).unwrap_err();
        assert!(matches!(err, ProtocolError::MalformedPayload(_)));
        assert!(goaway.payload.len() <= 64);
        assert_eq!(goaway.header.payload_len as usize, goaway.payload.len());
        assert!(std::str::from_utf8(&goaway.payload).is_ok());

        let mut strict_codec = FrameCodec::new(CodecLimits {
            max_recv_frame_bytes: 64,
            max_send_frame_bytes: 64,
        });
        let mut wire = BytesMut::new();
        strict_codec.encode(goaway, &mut wire).unwrap();

        // Inbound cap < 48 bytes (WelcomeMessage::ENCODED_LEN) still allows encoding WELCOME
        let tiny_recv_config = ServerHandshakeConfig {
            max_frame_bytes: 32,
            ..Default::default()
        };
        let limits = tiny_recv_config.codec_limits();
        assert_eq!(limits.max_recv_frame_bytes, 32);
        assert_eq!(limits.max_send_frame_bytes, DEFAULT_MAX_FRAME_BYTES);

        let short_hello = HelloMessage {
            version: 0,
            compression: 0,
            client_id: "c1".into(),
            capabilities: Capabilities::BATCH_PUBLISH,
        };
        let mut payload = BytesMut::new();
        short_hello.encode(&mut payload).unwrap();
        assert!(payload.len() <= 32);

        let welcome_frame = handle_hello_frame(
            &make_frame(Opcode::Hello, 0, 12, &payload),
            &tiny_recv_config,
        )
        .unwrap();
        let mut codec = FrameCodec::new(limits);
        let mut dst = BytesMut::new();
        codec.encode(welcome_frame, &mut dst).unwrap();
    }
}
