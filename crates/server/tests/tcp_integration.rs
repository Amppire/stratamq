use std::collections::HashMap;
use std::net::SocketAddr;

use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use protocol_core::{
    Capabilities, CodecLimits, DemandMessage, Frame, FrameCodec, FrameFlags, FrameHeader,
    HelloMessage, Opcode, PROTOCOL_VERSION_DRAFT0, WelcomeMessage,
};
use server::router::{AckBatchPayload, AckEntry, MetadataPayload, PublishResultPayload};
use server::{ServerConfig, start_server};
use strata_record::ProposedRecord;
use strata_record::batch::RecordBatchV0;
use strata_record::compression::CompressionCodec;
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
    assert_eq!(welcome_frame.header.stream_id, 0);
    assert_eq!(welcome_frame.header.request_id, 1);

    let mut welcome_bytes = welcome_frame.payload;
    let welcome = WelcomeMessage::decode(&mut welcome_bytes).expect("decode WELCOME payload");
    (framed, welcome)
}

#[tokio::test]
async fn handshake_publish_batch_demand_and_metadata() {
    let server = start_server(ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    })
    .await
    .expect("server start failed");

    let (mut client, welcome) =
        connect_and_handshake(server.local_addr(), "integration-client").await;
    assert_eq!(
        welcome.capabilities,
        Capabilities::BATCH_PUBLISH | Capabilities::DEMAND_WINDOW
    );

    // 1. PING on stream 0
    client
        .send(make_frame(Opcode::Ping, 0, 10, Bytes::from_static(b"hb")))
        .await
        .unwrap();
    let ping_reply = client.next().await.unwrap().unwrap();
    assert_eq!(ping_reply.header.opcode, Opcode::Ping);
    assert_eq!(ping_reply.header.request_id, 10);
    assert_eq!(ping_reply.payload, Bytes::from_static(b"hb"));

    // 2. Single PUBLISH on stream 1
    client
        .send(make_frame(
            Opcode::Publish,
            1,
            20,
            Bytes::from_static(b"hello-world"),
        ))
        .await
        .unwrap();
    let pub_resp = client.next().await.unwrap().unwrap();
    assert_eq!(pub_resp.header.opcode, Opcode::PublishResult);
    assert_eq!(pub_resp.header.stream_id, 1);
    assert_eq!(pub_resp.header.request_id, 20);
    let mut receipt_bytes = pub_resp.payload;
    let receipt = PublishResultPayload::decode(&mut receipt_bytes).unwrap();
    assert_eq!(receipt.first_position, 0);
    assert_eq!(receipt.record_count, 1);

    // 3. PUBLISH_BATCH (3 records) on stream 2
    let batch = RecordBatchV0 {
        producer_id: 7,
        producer_epoch: 1,
        first_sequence: 0,
        first_timestamp: 1_000,
        is_transactional: false,
        records: vec![
            ProposedRecord::new("rec-1").commit(1_000, None),
            ProposedRecord::new("rec-2").commit(1_001, None),
            ProposedRecord::new("rec-3").commit(1_002, None),
        ],
    };
    let encoded_batch = Bytes::from(batch.encode(CompressionCodec::None).unwrap());
    client
        .send(make_frame(Opcode::PublishBatch, 2, 21, encoded_batch))
        .await
        .unwrap();
    let batch_resp = client.next().await.unwrap().unwrap();
    assert_eq!(batch_resp.header.opcode, Opcode::PublishResult);
    assert_eq!(batch_resp.header.stream_id, 2);
    assert_eq!(batch_resp.header.request_id, 21);
    let mut batch_receipt_bytes = batch_resp.payload;
    let batch_receipt = PublishResultPayload::decode(&mut batch_receipt_bytes).unwrap();
    assert_eq!(batch_receipt.first_position, 1);
    assert_eq!(batch_receipt.record_count, 3);

    // 4. DEMAND on stream 3 -> receives DELIVER_BATCH with all 4 records
    let demand = DemandMessage {
        max_records: 10,
        max_bytes: 64 * 1024,
        wait_ms: 0,
        continuous: false,
    };
    let mut demand_buf = BytesMut::new();
    demand.encode(&mut demand_buf);
    client
        .send(make_frame(Opcode::Demand, 3, 30, demand_buf.freeze()))
        .await
        .unwrap();
    let deliver = client.next().await.unwrap().unwrap();
    assert_eq!(deliver.header.opcode, Opcode::DeliverBatch);
    assert_eq!(deliver.header.stream_id, 3);
    assert_eq!(deliver.header.request_id, 30);
    let delivered_batch = RecordBatchV0::decode(&deliver.payload).unwrap();
    assert_eq!(delivered_batch.records.len(), 4);
    assert_eq!(
        delivered_batch.records[0].payload().as_ref(),
        b"hello-world"
    );
    assert_eq!(delivered_batch.records[3].payload().as_ref(), b"rec-3");

    // 5. METADATA on stream 0 reflects 4 committed records
    client
        .send(make_frame(Opcode::Metadata, 0, 40, Bytes::new()))
        .await
        .unwrap();
    let meta_resp = client.next().await.unwrap().unwrap();
    assert_eq!(meta_resp.header.opcode, Opcode::Metadata);
    let mut meta_bytes = meta_resp.payload;
    let meta = MetadataPayload::decode(&mut meta_bytes).unwrap();
    assert_eq!(meta.record_count, 4);

    // Graceful client GOAWAY
    client
        .send(make_frame(Opcode::Goaway, 0, 99, Bytes::new()))
        .await
        .unwrap();
    assert!(client.next().await.is_none());

    server.shutdown().await;
}

#[tokio::test]
async fn multiple_concurrent_clients_and_multiplexed_streams() {
    let server = start_server(ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    })
    .await
    .unwrap();
    let addr = server.local_addr();

    let mut handles = Vec::new();
    for client_idx in 0u32..4 {
        handles.push(tokio::spawn(async move {
            let (mut client, _welcome) =
                connect_and_handshake(addr, &format!("client-{client_idx}")).await;

            // Pipeline 5 logical streams concurrently on one TCP connection
            let mut expected = HashMap::new();
            for stream_id in 1u32..=5 {
                let req_id = u64::from(client_idx) * 100 + u64::from(stream_id);
                let body = format!("c{client_idx}-s{stream_id}");
                client
                    .send(make_frame(
                        Opcode::Publish,
                        stream_id,
                        req_id,
                        Bytes::from(body),
                    ))
                    .await
                    .unwrap();
                expected.insert(req_id, stream_id);
            }

            // Responses may arrive in any order across multiplexed streams
            for _ in 0..5 {
                let resp = client.next().await.unwrap().unwrap();
                assert_eq!(resp.header.opcode, Opcode::PublishResult);
                let expected_stream = expected
                    .remove(&resp.header.request_id)
                    .expect("unexpected request_id");
                assert_eq!(resp.header.stream_id, expected_stream);
            }
            assert!(expected.is_empty());

            client
                .send(make_frame(Opcode::Goaway, 0, 999, Bytes::new()))
                .await
                .unwrap();
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    assert_eq!(server.broker().journal.read().await.len(), 20);
    server.shutdown().await;
}

#[tokio::test]
async fn ack_batch_validates_and_commits_leases() {
    let server = start_server(ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    })
    .await
    .unwrap();

    let (mut client, _) = connect_and_handshake(server.local_addr(), "ack-worker").await;

    // Publish a record so it is registered in WorkState
    client
        .send(make_frame(
            Opcode::Publish,
            1,
            1,
            Bytes::from_static(b"job-1"),
        ))
        .await
        .unwrap();
    let _ = client.next().await.unwrap().unwrap();

    // Acquire lease directly on broker WorkState
    let now = server.broker().clock.now_millis();
    let leases = server
        .broker()
        .work
        .lock()
        .await
        .acquire(ConsumerId::new(), now, 30_000, 1);
    assert_eq!(leases.len(), 1);
    let lease = leases[0];

    // Stale generation ACK returns Opcode::Error without closing connection
    let bad_ack = AckBatchPayload {
        entries: vec![AckEntry {
            record_id: lease.record_id,
            lease_id: lease.lease_id,
            generation: lease.generation + 99,
        }],
    };
    let mut bad_buf = BytesMut::new();
    bad_ack.encode(&mut bad_buf);
    client
        .send(make_frame(Opcode::AckBatch, 1, 2, bad_buf.freeze()))
        .await
        .unwrap();
    let err_resp = client.next().await.unwrap().unwrap();
    assert_eq!(err_resp.header.opcode, Opcode::Error);
    assert_eq!(err_resp.header.request_id, 2);

    // Valid ACK commits lease
    let ok_ack = AckBatchPayload {
        entries: vec![AckEntry {
            record_id: lease.record_id,
            lease_id: lease.lease_id,
            generation: lease.generation,
        }],
    };
    let mut ok_buf = BytesMut::new();
    ok_ack.encode(&mut ok_buf);
    client
        .send(make_frame(Opcode::AckBatch, 1, 3, ok_buf.freeze()))
        .await
        .unwrap();
    let ok_resp = client.next().await.unwrap().unwrap();
    assert_eq!(ok_resp.header.opcode, Opcode::AckBatch);
    assert_eq!(ok_resp.header.request_id, 3);

    let work = server.broker().work.lock().await;
    assert_eq!(
        work.state(lease.record_id).unwrap().status,
        WorkStatus::Complete
    );
    drop(work);

    server.shutdown().await;
}

#[tokio::test]
async fn unknown_opcode_returns_error_and_keeps_connection_alive() {
    let server = start_server(ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    })
    .await
    .unwrap();

    let (mut client, _) = connect_and_handshake(server.local_addr(), "ext-client").await;

    client
        .send(make_frame(Opcode::Unknown(0x9999), 5, 77, Bytes::new()))
        .await
        .unwrap();
    let err_frame = client.next().await.unwrap().unwrap();
    assert_eq!(err_frame.header.opcode, Opcode::Error);
    assert_eq!(err_frame.header.stream_id, 5);
    assert_eq!(err_frame.header.request_id, 77);

    // Connection remains healthy after unknown opcode error
    client
        .send(make_frame(Opcode::Ping, 0, 78, Bytes::from_static(b"ok")))
        .await
        .unwrap();
    let pong = client.next().await.unwrap().unwrap();
    assert_eq!(pong.header.opcode, Opcode::Ping);
    assert_eq!(pong.header.request_id, 78);

    server.shutdown().await;
}

#[tokio::test]
async fn incompatible_version_handshake_sends_goaway_and_closes() {
    let server = start_server(ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    })
    .await
    .unwrap();

    let stream = TcpStream::connect(server.local_addr()).await.unwrap();
    let mut client = Framed::new(stream, FrameCodec::new(CodecLimits::default()));

    let bad_hello = HelloMessage {
        version: 0x05,
        compression: 0,
        client_id: "future-client".into(),
        capabilities: Capabilities::empty(),
    };
    let mut buf = BytesMut::new();
    bad_hello.encode(&mut buf).unwrap();
    client
        .send(make_frame(Opcode::Hello, 0, 1, buf.freeze()))
        .await
        .unwrap();

    let goaway = client.next().await.unwrap().unwrap();
    assert_eq!(goaway.header.opcode, Opcode::Goaway);
    assert!(client.next().await.is_none());

    server.shutdown().await;
}

#[tokio::test]
async fn server_shutdown_notifies_connected_clients_with_goaway() {
    let server = start_server(ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    })
    .await
    .unwrap();

    let (mut client, _) = connect_and_handshake(server.local_addr(), "idle-client").await;

    let shutdown_task = tokio::spawn(async move {
        server.shutdown().await;
    });

    let goaway = client.next().await.unwrap().unwrap();
    assert_eq!(goaway.header.opcode, Opcode::Goaway);
    assert!(client.next().await.is_none());

    shutdown_task.await.unwrap();
}
