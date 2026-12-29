#![forbid(unsafe_code)]

pub mod connection;
pub mod router;
pub mod session;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use protocol_core::ServerHandshakeConfig;
use strata_types::{Clock, SystemClock};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tracing::{error, info};

use crate::connection::run_connection;
use crate::router::BrokerState;

pub const DEFAULT_BIND_ADDR: &str = "0.0.0.0:7421";
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind_addr: SocketAddr,
    pub handshake: ServerHandshakeConfig,
    pub shutdown_timeout: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: DEFAULT_BIND_ADDR
                .parse()
                .expect("DEFAULT_BIND_ADDR is a valid SocketAddr"),
            handshake: ServerHandshakeConfig::default(),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
        }
    }
}

/// Running TCP NMP server handle that exposes the bound address, shared broker state,
/// and a graceful shutdown trigger.
pub struct ServerHandle {
    local_addr: SocketAddr,
    broker: Arc<BrokerState>,
    shutdown_tx: watch::Sender<bool>,
    accept_task: JoinHandle<()>,
}

impl ServerHandle {
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    #[must_use]
    pub fn broker(&self) -> &Arc<BrokerState> {
        &self.broker
    }

    /// Signal all active connections to stop and wait for the listener loop and
    /// active connection tasks to drain.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.accept_task.await;
    }
}

/// Bind a TCP listener and spawn the accept loop for incoming NMP connections.
pub async fn start_server(config: ServerConfig) -> std::io::Result<ServerHandle> {
    start_server_with_clock(config, Arc::new(SystemClock)).await
}

/// Bind a TCP listener using a caller-supplied [`Clock`] (useful for deterministic tests).
pub async fn start_server_with_clock(
    config: ServerConfig,
    clock: Arc<dyn Clock>,
) -> std::io::Result<ServerHandle> {
    let listener = TcpListener::bind(config.bind_addr).await?;
    let local_addr = listener.local_addr()?;
    let shutdown_timeout = config.shutdown_timeout;
    let broker = Arc::new(BrokerState::new(config.handshake, clock));
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    info!(%local_addr, "StrataMQ NMP/TCP server listening");

    let broker_loop = Arc::clone(&broker);
    let accept_task = tokio::spawn(async move {
        let mut connections = JoinSet::new();

        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        info!("Shutdown signal received; stopping accept loop");
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, peer_addr)) => {
                            let _ = stream.set_nodelay(true);
                            let broker_conn = Arc::clone(&broker_loop);
                            let conn_shutdown = shutdown_rx.clone();
                            connections.spawn(async move {
                                run_connection(
                                    stream,
                                    peer_addr,
                                    broker_conn,
                                    conn_shutdown,
                                    shutdown_timeout,
                                )
                                .await;
                            });
                        }
                        Err(err) => {
                            error!(error = %err, "Failed to accept TCP connection");
                        }
                    }
                }
                Some(join_res) = connections.join_next(), if !connections.is_empty() => {
                    if let Err(err) = join_res {
                        error!(error = %err, "Connection task panicked");
                    }
                }
            }
        }

        // Wait for all active connection tasks to finish bounded teardown.
        while let Some(join_res) = connections.join_next().await {
            if let Err(err) = join_res {
                error!(error = %err, "Connection task panicked during shutdown");
            }
        }
    });

    Ok(ServerHandle {
        local_addr,
        broker,
        shutdown_tx,
        accept_task,
    })
}
