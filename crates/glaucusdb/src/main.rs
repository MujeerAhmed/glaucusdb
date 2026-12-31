mod aggregate;
mod api;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use glaucus_storage::{Config, Engine};

#[derive(Parser)]
#[command(name = "glaucusdb", version, about)]
struct Args {
    /// Directory for the write-ahead log and Parquet partitions.
    #[arg(long, default_value = "./glaucus-data")]
    data_dir: PathBuf,
    /// Address to serve the HTTP API on. There is no authentication yet.
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: SocketAddr,
    /// Width of one time partition.
    #[arg(long, default_value_t = 24, value_parser = clap::value_parser!(i64).range(1..))]
    partition_hours: i64,
    /// Flush the in-memory buffer to Parquet once it holds this many points.
    #[arg(long, default_value_t = 1_000_000)]
    flush_points: usize,
    /// Also flush the in-memory buffer on this interval.
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..))]
    flush_interval_secs: u64,
    /// Delete partitions older than this many days. Unset keeps data forever.
    #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
    retention_days: Option<i64>,
    /// fsync the write-ahead log on every write (slower, loses nothing on power failure).
    #[arg(long)]
    sync_wal: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    let engine = Arc::new(Engine::open(Config {
        dir: args.data_dir.clone(),
        partition_ms: args.partition_hours * 3_600_000,
        flush_points: args.flush_points,
        sync_wal: args.sync_wal,
    })?);

    tokio::spawn(maintain(
        engine.clone(),
        Duration::from_secs(args.flush_interval_secs),
        args.retention_days,
    ));

    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    tracing::info!(
        "GlaucusDB listening on {}, data in {}",
        args.listen,
        args.data_dir.display()
    );
    axum::serve(listener, api::router(engine.clone()))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    tracing::info!("shutting down, flushing buffered points");
    engine.flush()?;
    Ok(())
}

async fn maintain(engine: Arc<Engine>, every: Duration, retention_days: Option<i64>) {
    let mut ticker = tokio::time::interval(every);
    ticker.tick().await;
    loop {
        ticker.tick().await;
        let engine = engine.clone();
        let done = tokio::task::spawn_blocking(move || {
            engine.flush()?;
            if let Some(days) = retention_days {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                let dropped = engine.drop_before(now - days * 86_400_000)?;
                if dropped > 0 {
                    tracing::info!("retention removed {dropped} partition(s)");
                }
            }
            Ok::<_, glaucus_storage::Error>(())
        })
        .await;
        match done {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::error!("maintenance failed: {e}"),
            Err(e) => tracing::error!("maintenance task panicked: {e}"),
        }
    }
}
