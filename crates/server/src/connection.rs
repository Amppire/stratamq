use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use protocol_core::{
    Frame, FrameCodec, Opcode, WelcomeMessage, build_goaway_frame, decode_hello_frame,
    handle_hello_frame,
};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};
use tokio_util::codec::Framed;
use tracing::{debug, info, warn};

use crate::router::{BrokerState, DispatchOutcome, dispatch_frame, drain_active_streams};
use crate::session::SessionState;

const OUTBOUND_CHANNEL_CAPACITY: usize = 256;
const MAX_IN_FLIGHT_REQUESTS: usize = 64;

/// Per-connection Tokio actor that performs the NMP Draft 0 handshake and runs the
/// multiplexed frame read/write loop until `GOAWAY`, peer disconnect, or server shutdown.
pub async fn run_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    broker: Arc<BrokerState>,
    mut shutdown_rx: watch::Receiver<bool>,
    shutdown_timeout: Duration,
) {
    let codec = FrameCodec::new(broker.handshake_config.codec_limits());
    let framed = Framed::new(stream, codec);
    let (mut sink, mut reader) = framed.split();

    let (writer_tx, mut writer_rx) = mpsc::channel::<Frame>(OUTBOUND_CHANNEL_CAPACITY);

    // Dedicated writer task so concurrent logical streams never block each other on writes.
    let mut writer_task = tokio::spawn(async move {
        while let Some(frame) = writer_rx.recv().await {
            if let Err(err) = sink.send(frame).await {
                debug!(%peer_addr, error = %err, "Failed to write outbound frame");
                break;
            }
        }
        let _ = sink.close().await;
    });

    // Phase 1: Strict HELLO / WELCOME handshake on the first frame.
    let first_frame = tokio::select! {
        changed = shutdown_rx.changed() => {
            if changed.is_err() || *shutdown_rx.borrow() {
                debug!(%peer_addr, "Server shutting down before handshake completed");
            }
            drop(writer_tx);
            let _ = tokio::time::timeout(shutdown_timeout, &mut writer_task).await;
            writer_task.abort();
            return;
        }
        item = reader.next() => {
            match item {
                Some(Ok(frame)) => frame,
                Some(Err(err)) => {
                    warn!(%peer_addr, error = %err, "Protocol error during handshake");
                    drop(writer_tx);
                    let _ = tokio::time::timeout(shutdown_timeout, &mut writer_task).await;
                    writer_task.abort();
                    return;
                }
                None => {
                    debug!(%peer_addr, "Client disconnected before handshake");
                    drop(writer_tx);
                    let _ = tokio::time::timeout(shutdown_timeout, &mut writer_task).await;
                    writer_task.abort();
                    return;
                }
            }
        }
    };

    let welcome_frame = match handle_hello_frame(&first_frame, &broker.handshake_config) {
        Ok(frame) => frame,
        Err((err, goaway_frame)) => {
            warn!(%peer_addr, error = %err, "Handshake rejected; sending GOAWAY");
            let deadline = Instant::now() + shutdown_timeout;
            let _ = timeout_at(deadline, writer_tx.send(goaway_frame)).await;
            drop(writer_tx);
            if timeout_at(deadline, &mut writer_task).await.is_err() {
                writer_task.abort();
            }
            return;
        }
    };

    let hello = decode_hello_frame(&first_frame)
        .expect("handle_hello_frame already validated HELLO payload");
    let mut welcome_bytes = welcome_frame.payload.clone();
    let welcome = WelcomeMessage::decode(&mut welcome_bytes)
        .expect("handle_hello_frame produced a valid WELCOME payload");

    let session = Arc::new(Mutex::new(SessionState::from_handshake(&hello, &welcome)));
    info!(
        %peer_addr,
        session_id = ?welcome.session_id,
        client_id = %hello.client_id,
        "NMP session established"
    );

    if writer_tx.send(welcome_frame).await.is_err() {
        drop(writer_tx);
        let _ = tokio::time::timeout(shutdown_timeout, &mut writer_task).await;
        writer_task.abort();
        return;
    }

    // Phase 2: Multiplexed read/dispatch loop across logical streams.
    let mut in_flight = JoinSet::new();
    let mut journal_rx = broker.subscribe_journal_updates();
    let mut pending_goaway: Option<Frame> = None;

    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    debug!(%peer_addr, "Sending GOAWAY due to server shutdown");
                    pending_goaway = Some(build_goaway_frame(0, 0, "server shutting down"));
                    break;
                }
            }
            Some(join_res) = in_flight.join_next(), if !in_flight.is_empty() => {
                if let Err(err) = join_res {
                    warn!(%peer_addr, error = %err, "Stream dispatch task panicked");
                }
            }
            changed = journal_rx.changed(), if in_flight.len() < MAX_IN_FLIGHT_REQUESTS => {
                if changed.is_ok() {
                    let broker_task = Arc::clone(&broker);
                    let session_task = Arc::clone(&session);
                    let tx_task = writer_tx.clone();
                    in_flight.spawn(async move {
                        let frames = drain_active_streams(&broker_task, &session_task).await;
                        for resp in frames {
                            if tx_task.send(resp).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            }
            item = reader.next(), if in_flight.len() < MAX_IN_FLIGHT_REQUESTS => {
                match item {
                    Some(Ok(frame)) => {
                        if frame.header.stream_id == 0 && frame.header.opcode == Opcode::Goaway {
                            info!(%peer_addr, "Client sent GOAWAY; closing session gracefully");
                            break;
                        }

                        let broker_task = Arc::clone(&broker);
                        let session_task = Arc::clone(&session);
                        let tx_task = writer_tx.clone();

                        in_flight.spawn(async move {
                            match dispatch_frame(&broker_task, &session_task, frame).await {
                                DispatchOutcome::Responses(frames) => {
                                    for resp in frames {
                                        if tx_task.send(resp).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                                DispatchOutcome::Close => {}
                            }
                        });
                    }
                    Some(Err(err)) => {
                        warn!(%peer_addr, error = %err, "Frame decode error; closing connection");
                        pending_goaway = Some(build_goaway_frame(0, 0, &err.to_string()));
                        break;
                    }
                    None => {
                        debug!(%peer_addr, "Client closed TCP connection");
                        break;
                    }
                }
            }
        }
    }

    // Bounded graceful teardown: enqueue GOAWAY, drain in-flight tasks, and flush writer
    // within `shutdown_timeout`; abort stalled tasks if a non-reading peer blocks teardown.
    let deadline = Instant::now() + shutdown_timeout;

    if let Some(goaway) = pending_goaway {
        let _ = timeout_at(deadline, writer_tx.send(goaway)).await;
    }

    let drain_res = timeout_at(deadline, async {
        while let Some(join_res) = in_flight.join_next().await {
            if let Err(err) = join_res {
                warn!(%peer_addr, error = %err, "Stream dispatch task panicked during teardown");
            }
        }
    })
    .await;
    if drain_res.is_err() {
        warn!(%peer_addr, "Teardown deadline expired while draining in-flight tasks; aborting");
        in_flight.abort_all();
    }

    session.lock().await.clear_streams();
    drop(writer_tx);

    if timeout_at(deadline, &mut writer_task).await.is_err() {
        warn!(%peer_addr, "Teardown deadline expired while flushing writer; aborting");
        writer_task.abort();
    }

    debug!(%peer_addr, "Connection actor exited cleanly");
}
