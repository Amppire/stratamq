#![forbid(unsafe_code)]

use std::net::SocketAddr;

use server::{DEFAULT_BIND_ADDR, ServerConfig, start_server};
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let bind_addr: SocketAddr = std::env::var("STRATAMQ_BIND_ADDR")
        .unwrap_or_else(|_| DEFAULT_BIND_ADDR.to_string())
        .parse()?;

    let handle = start_server(ServerConfig {
        bind_addr,
        ..Default::default()
    })
    .await?;

    info!(addr = %handle.local_addr(), "StrataMQ server running; press Ctrl+C to stop");
    tokio::signal::ctrl_c().await?;
    info!("Ctrl+C received; shutting down gracefully");
    handle.shutdown().await;
    Ok(())
}
