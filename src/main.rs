use scootgate::{ScootGateConfig, ScootGateService};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config_path = parse_config_path()?;
    let config = ScootGateConfig::load(&config_path)?;
    init_tracing(&config.log.level);

    let grace_period = config.shutdown.grace_period();
    let service = ScootGateService::bind(&config).await?;
    let health = service.health();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut service_task = tokio::spawn(service.run(shutdown_rx));

    tokio::select! {
        result = &mut service_task => flatten_service_result(result),
        signal = wait_for_shutdown_signal() => {
            let signal = signal?;
            info!(signal, "scootgate shutdown signal received");
            health.begin_draining();
            let _ = shutdown_tx.send(true);
            match tokio::time::timeout(grace_period, &mut service_task).await {
                Ok(result) => flatten_service_result(result),
                Err(_) => {
                    warn!(
                        grace_period_secs = grace_period.as_secs(),
                        "scootgate graceful shutdown timed out; aborting remaining requests"
                    );
                    service_task.abort();
                    let _ = service_task.await;
                    Ok(())
                }
            }
        }
    }
}

fn flatten_service_result(
    result: Result<anyhow::Result<()>, tokio::task::JoinError>,
) -> anyhow::Result<()> {
    result.map_err(|e| anyhow::anyhow!("scootgate service task failed: {e}"))?
}

#[cfg(unix)]
async fn wait_for_shutdown_signal() -> anyhow::Result<&'static str> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut sigterm = signal(SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result.map(|()| "SIGINT").map_err(Into::into),
        _ = sigterm.recv() => Ok("SIGTERM"),
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown_signal() -> anyhow::Result<&'static str> {
    tokio::signal::ctrl_c().await?;
    Ok("CTRL_C")
}

fn parse_config_path() -> anyhow::Result<String> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("-c" | "--config") => args
            .next()
            .ok_or_else(|| anyhow::anyhow!("--config requires a TOML file path")),
        Some("-h" | "--help") | None => {
            eprintln!("Usage: scootgate --config scootgate.toml");
            std::process::exit(0);
        }
        Some(other) => anyhow::bail!("unknown argument {other:?}; expected --config PATH"),
    }
}

fn init_tracing(level: &str) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(format!("scootgate={level},warn")));
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_target(false)
        .flatten_event(true)
        .init();
}
