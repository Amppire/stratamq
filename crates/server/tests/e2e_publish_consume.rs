use std::net::SocketAddr;

use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use protocol_core::{
    Capabilities, CodecLimits, DemandMessage, Frame, FrameCodec, FrameFlags, FrameHeader,
    HelloMessage, Opcode, PROTOCOL_VERSION_DRAFT0, WelcomeMessage, WindowUpdateMessage,
};
use server::router::{AckBatchPayload, AckEntry, PublishResultPayload};
use server::{ServerConfig, start_server};
use strata_journal::Durability;
use strata_record::batch::RecordBatchV0;
use strata_record::compression::CompressionCodec;
use strata_record::{ProposedRecord, Subject};
use strata_subscription::WorkStatus;
use strata_types::ConsumerId;
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

fn make_frame(opcode: Opcode, stream_id: u32, request_id: u64, payload: Bytes) -> Frame {
    Frame {
        header: FrameHeader {
            version: PROTOCOL_VERSION_DRAFT0,
            flags: FrameFlags::empty(),
            opcode,
            stream_id,
            request_id,
            payload_len: payload.len() as u32,
        },
        payload,
    }
}

async fn connect_and_handshake(
    addr: SocketAddr,
    client_id: &str,
) -> (Framed<TcpStream, FrameCodec>, WelcomeMessage) {
    let stream = TcpStream::connect(addr).await.expect("connect failed");
    let mut framed = Framed::new(stream, FrameCodec::new(CodecLimits::default()));

    let hello = HelloMessage {
        version: PROTOCOL_VERSION_DRAFT0,
        compression: 0,
        client_id: client_id.into(),
        capabilities: Capabilities::BATCH_PUBLISH | Capabilities::DEMAND_WINDOW,
    };
    let mut payload = BytesMut::new();
    hello.encode(&mut payload).unwrap();

    framed
        .send(make_frame(Opcode::Hello, 0, 1, payload.freeze()))
        .await
        .expect("send HELLO failed");

    let welcome_frame = framed
        .next()
        .await
        .expect("stream closed before WELCOME")
        .expect("decode WELCOME frame failed");
    assert_eq!(welcome_frame.header.opcode, Opcode::Welcome);
    let mut welcome_bytes = welcome_frame.payload;
    let welcome = WelcomeMessage::decode(&mut welcome_bytes).expect("decode WELCOME payload");
    (framed, welcome)
}

#[tokio::test]
async fn e2e_publish_batch_10_records_and_consume_via_stream_and_work() {
    let server = start_server(ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    })
    .await
    .expect("server start failed");

    let (mut client, _) = connect_and_handshake(server.local_addr(), "e2e-client").await;

    // Build a 10-record RecordBatchV0 with subjects, keys, and headers.
    let records = (0..10u64)
        .map(|i| {
            ProposedRecord::new(format!("event-{i}"))
                .with_subject(Subject::new("orders.e2e"))
                .with_key(format!("key-{i}"))
                .with_header("seq", format!("{i}"))
                .commit(10_000 + i, None)
        })
        .collect();

    let batch = RecordBatchV0 {
        producer_id: 101,
        producer_epoch: 1,
        first_sequence: 0,
        first_timestamp: 10_000,
        is_transactional: false,
        records,
    };
    let wire = Bytes::from(batch.encode(CompressionCodec::None).unwrap());

    client
        .send(make_frame(Opcode::PublishBatch, 1, 10, wire))
        .await
        .unwrap();

    let resp = client.next().await.unwrap().unwrap();
    assert_eq!(resp.header.opcode, Opcode::PublishResult);
    assert_eq!(resp.header.stream_id, 1);
    assert_eq!(resp.header.request_id, 10);

    let mut receipt_bytes = resp.payload;
    let receipt = PublishResultPayload::decode(&mut receipt_bytes).unwrap();
    assert_eq!(receipt.first_position, 0);
    assert_eq!(receipt.record_count(), 10);
    assert_eq!(receipt.durability, Durability::InMemory);
    assert!(!receipt.deduplicated);

    // Verify Journal committed the exact same broker-assigned RecordIds and subject revisions.
    {
        let journal = server.broker().journal.read().await;
        assert_eq!(journal.len(), 10);
        for (idx, expected_id) in receipt.record_ids.iter().enumerate() {
            let rec = journal.get(idx).unwrap();
            assert_eq!(rec.id(), *expected_id);
            assert_eq!(rec.revision(), Some(idx as u64));
        }
    }

    // Consume all 10 records via DEMAND -> DELIVER_BATCH and verify content & metadata.
    let demand = DemandMessage {
        max_records: 10,
        max_bytes: 64 * 1024,
        wait_ms: 0,
        continuous: false,
    };
    let mut demand_buf = BytesMut::new();
    demand.encode(&mut demand_buf);
    client
        .send(make_frame(Opcode::Demand, 2, 11, demand_buf.freeze()))
        .await
        .unwrap();

    let deliver = client.next().await.unwrap().unwrap();
    assert_eq!(deliver.header.opcode, Opcode::DeliverBatch);
    let delivered = RecordBatchV0::decode(&deliver.payload).unwrap();
    assert_eq!(delivered.records.len(), 10);
    for (i, rec) in delivered.records.iter().enumerate() {
        assert_eq!(rec.payload().as_ref(), format!("event-{i}").as_bytes());
        assert_eq!(rec.subject().map(|s| s.as_str()), Some("orders.e2e"));
        assert_eq!(rec.revision(), Some(i as u64));
        assert_eq!(
            rec.key().map(AsRef::as_ref),
            Some(format!("key-{i}").as_bytes())
        );
    }

    // Acquire all 10 records via WorkState and verify lease RecordIds match published RecordIds.
    let now = server.broker().clock.now_millis();
    let leases = server
        .broker()
        .work
        .lock()
        .await
        .acquire(ConsumerId::new(), now, 30_000, 10);
    assert_eq!(leases.len(), 10);
    let leased_ids: Vec<_> = leases.iter().map(|l| l.record_id).collect();
    assert_eq!(leased_ids, receipt.record_ids);

    // Commit all 10 leases over TCP via ACK_BATCH.
    let ack = AckBatchPayload {
        entries: leases
            .iter()
            .map(|l| AckEntry {
                record_id: l.record_id,
                lease_id: l.lease_id,
                generation: l.generation,
            })
            .collect(),
    };
    let mut ack_buf = BytesMut::new();
    ack.encode(&mut ack_buf);
    client
        .send(make_frame(Opcode::AckBatch, 3, 12, ack_buf.freeze()))
        .await
        .unwrap();
    let ack_resp = client.next().await.unwrap().unwrap();
    assert_eq!(ack_resp.header.opcode, Opcode::AckBatch);

    let work = server.broker().work.lock().await;
    for id in &receipt.record_ids {
        assert_eq!(work.state(*id).unwrap().status, WorkStatus::Complete);
    }
    drop(work);

    server.shutdown().await;
}

#[tokio::test]
async fn e2e_duplicate_publish_batch_retry_returns_prior_receipt() {
    let server = start_server(ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    })
    .await
    .unwrap();

    let (mut client, _) = connect_and_handshake(server.local_addr(), "idempotent-producer").await;

    let batch = RecordBatchV0 {
        producer_id: 777,
        producer_epoch: 2,
        first_sequence: 50,
        first_timestamp: 20_000,
        is_transactional: false,
        records: vec![
            ProposedRecord::new("tx-1").commit(20_000, None),
            ProposedRecord::new("tx-2").commit(20_001, None),
        ],
    };
    let wire = Bytes::from(batch.encode(CompressionCodec::None).unwrap());

    // Initial publish
    client
        .send(make_frame(Opcode::PublishBatch, 1, 1, wire.clone()))
        .await
        .unwrap();
    let mut first_bytes = client.next().await.unwrap().unwrap().payload;
    let first = PublishResultPayload::decode(&mut first_bytes).unwrap();
    assert!(!first.deduplicated);
    assert_eq!(first.record_count(), 2);

    // Duplicate retry after simulated disconnect/reconnect
    drop(client);
    let (mut reconnected, _) =
        connect_and_handshake(server.local_addr(), "idempotent-producer").await;
    reconnected
        .send(make_frame(Opcode::PublishBatch, 1, 2, wire))
        .await
        .unwrap();
    let mut retry_bytes = reconnected.next().await.unwrap().unwrap().payload;
    let retry = PublishResultPayload::decode(&mut retry_bytes).unwrap();

    assert!(retry.deduplicated);
    assert_eq!(retry.first_position, first.first_position);
    assert_eq!(retry.commit_ts, first.commit_ts);
    assert_eq!(retry.record_ids, first.record_ids);
    assert_eq!(server.broker().journal.read().await.len(), 2);

    server.shutdown().await;
}

#[tokio::test]
async fn e2e_corrupted_crc32c_batch_rejected_without_committing() {
    let server = start_server(ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    })
    .await
    .unwrap();

    let (mut client, _) = connect_and_handshake(server.local_addr(), "crc-client").await;

    let batch = RecordBatchV0 {
        producer_id: 5,
        producer_epoch: 1,
        first_sequence: 0,
        first_timestamp: 1_000,
        is_transactional: false,
        records: vec![ProposedRecord::new("integrity-check").commit(1_000, None)],
    };
    let mut corrupted = batch.encode(CompressionCodec::None).unwrap();
    let last = corrupted.len() - 1;
    corrupted[last] ^= 0xFF;

    client
        .send(make_frame(
            Opcode::PublishBatch,
            1,
            1,
            Bytes::from(corrupted),
        ))
        .await
        .unwrap();
    let err = client.next().await.unwrap().unwrap();
    assert_eq!(err.header.opcode, Opcode::Error);
    assert!(server.broker().journal.read().await.is_empty());

    // Connection remains healthy after CRC error
    client
        .send(make_frame(Opcode::Ping, 0, 2, Bytes::from_static(b"alive")))
        .await
        .unwrap();
    let pong = client.next().await.unwrap().unwrap();
    assert_eq!(pong.header.opcode, Opcode::Ping);

    server.shutdown().await;
}

#[tokio::test]
async fn e2e_oversized_record_demand_forward_progress_and_window_update() {
    let server = start_server(ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    })
    .await
    .unwrap();

    let (mut client, _) = connect_and_handshake(server.local_addr(), "oversized-consumer").await;

    // Publish two 4 KiB records.
    let big_payload = Bytes::from(vec![0x5A; 4096]);
    for req_id in 1u64..=2 {
        client
            .send(make_frame(Opcode::Publish, 1, req_id, big_payload.clone()))
            .await
            .unwrap();
        let ack = client.next().await.unwrap().unwrap();
        assert_eq!(ack.header.opcode, Opcode::PublishResult);
    }

    // Consumer grants DEMAND with max_bytes = 1024 (< 4096 record size).
    // Forward-progress rule (#57) delivers 1 record instead of stalling permanently,
    // saturates remaining_bytes to 0, and halts until WINDOW_UPDATE.
    let demand = DemandMessage {
        max_records: 5,
        max_bytes: 1024,
        wait_ms: 0,
        continuous: true,
    };
    let mut demand_buf = BytesMut::new();
    demand.encode(&mut demand_buf);
    client
        .send(make_frame(Opcode::Demand, 2, 10, demand_buf.freeze()))
        .await
        .unwrap();

    let first_deliver = client.next().await.unwrap().unwrap();
    assert_eq!(first_deliver.header.opcode, Opcode::DeliverBatch);
    let first_batch = RecordBatchV0::decode(&first_deliver.payload).unwrap();
    assert_eq!(first_batch.records.len(), 1);
    assert_eq!(first_batch.records[0].payload().len(), 4096);

    // Replenish with WINDOW_UPDATE (1024 bytes) -> second 4 KiB record is delivered.
    let update = WindowUpdateMessage {
        additional_records: 0,
        additional_bytes: 1024,
    };
    let mut update_buf = BytesMut::new();
    update.encode(&mut update_buf);
    client
        .send(make_frame(Opcode::WindowUpdate, 2, 11, update_buf.freeze()))
        .await
        .unwrap();

    let second_deliver = client.next().await.unwrap().unwrap();
    assert_eq!(second_deliver.header.opcode, Opcode::DeliverBatch);
    let second_batch = RecordBatchV0::decode(&second_deliver.payload).unwrap();
    assert_eq!(second_batch.records.len(), 1);
    assert_eq!(second_batch.records[0].payload().len(), 4096);

    server.shutdown().await;
}

#[tokio::test]
async fn e2e_expired_demand_window_rejects_window_update() {
    use server::start_server_with_clock;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use strata_types::Clock;

    struct TestClock(AtomicU64);
    impl Clock for TestClock {
        fn now_millis(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let server = start_server_with_clock(
        ServerConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..Default::default()
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
    )
    .await
    .unwrap();

    let (mut client, _) = connect_and_handshake(server.local_addr(), "expiry-client").await;

    // Open a DEMAND window that expires after 500 ms (at t = 1500).
    let demand = DemandMessage {
        max_records: 5,
        max_bytes: 4096,
        wait_ms: 500,
        continuous: true,
    };
    let mut demand_buf = BytesMut::new();
    demand.encode(&mut demand_buf);
    client
        .send(make_frame(Opcode::Demand, 2, 1, demand_buf.freeze()))
        .await
        .unwrap();

    // Wait briefly for DEMAND to be processed, then advance clock past expiry.
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    clock.0.store(2_000, Ordering::SeqCst);

    // WINDOW_UPDATE on expired window must return Opcode::Error.
    let update = WindowUpdateMessage {
        additional_records: 5,
        additional_bytes: 4096,
    };
    let mut update_buf = BytesMut::new();
    update.encode(&mut update_buf);
    client
        .send(make_frame(Opcode::WindowUpdate, 2, 2, update_buf.freeze()))
        .await
        .unwrap();

    let err_frame = client.next().await.unwrap().unwrap();
    assert_eq!(err_frame.header.opcode, Opcode::Error);
    assert_eq!(err_frame.header.stream_id, 2);
    assert_eq!(err_frame.header.request_id, 2);

    server.shutdown().await;
}
