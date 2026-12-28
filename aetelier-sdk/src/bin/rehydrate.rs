//! Batch rehydration CLI — repair persisted trade parquets from venue REST.
//!
//! Scans a trades directory, set-differences the persisted prints against the
//! venue's REST trades endpoint over the same id range, and writes one
//! `*_rehydrated` parquet holding the complete merged set (originals
//! untouched; recovered rows carry `origin = rest`). Prints the report as
//! JSON on stdout.
//!
//! Usage:
//!   rehydrate --trades-dir datasets/collected/binance/trades \
//!             --exchange binance --symbol BTCUSDT
//!
//! Venue coverage follows the live-reconciliation fetcher registry
//! (binance / bitso / coinbase today); venues whose REST retention cannot
//! repair history exit with an explicit error rather than a silent no-op.

#![cfg_attr(
    not(test),
    warn(
        clippy::cast_lossless,
        clippy::dbg_macro,
        clippy::panic,
        clippy::todo,
        clippy::unimplemented,
        clippy::unwrap_used,
        unreachable_pub
    )
)]

use aetelier_connect::config::workers::CommonWorkerFields;
use clap::Parser;

#[derive(Parser, Debug)]
#[command(
    name = "rehydrate",
    about = "Repair persisted trade parquets from the venue REST trades endpoint"
)]
struct Args {
    /// Directory holding the trades parquet files to repair.
    #[arg(long)]
    trades_dir: std::path::PathBuf,
    /// Venue id (e.g. binance, bitso, coinbase).
    #[arg(long)]
    exchange: String,
    /// Venue wire symbol (e.g. BTCUSDT, btc_mxn, BTC-USD).
    #[arg(long)]
    symbol: String,
    #[arg(long, requires = "quote")]
    base: Option<String>,
    #[arg(long, requires = "base")]
    quote: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    let Some(fetcher) =
        aetelier_connect::framework::reconcile::trades_rest_fetcher(&args.exchange)
    else {
        anyhow::bail!(
            "venue '{}' has no REST trades fetcher — its retention cannot \
             repair history (see the completeness product's venue matrix)",
            args.exchange
        );
    };
    let worker = CommonWorkerFields {
        exchange: args.exchange.clone(),
        symbol: args.symbol.clone(),
        base: args.base,
        quote: args.quote,
        market_type: Default::default(),
        environment: Default::default(),
        datatypes: Default::default(),
        channel_capacity: None,
        staleness_timeout_secs: None,
        gap_threshold_secs: None,
        reconnect: None,
    };
    let instrument = worker.instrument()?;
    let pair = instrument
        .as_pair()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("venue '{}' has no pairs", args.exchange))?;

    let report = aetelier_io::rehydrate::rehydrate_trades_dir(
        &args.trades_dir,
        &args.exchange,
        &args.symbol,
        &pair,
        fetcher.as_ref(),
    )
    .await?;

    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
