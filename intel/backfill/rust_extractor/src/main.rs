//! Old Faithful (Jetstreamer) -> 6-table zstd Parquet -> S3 Extractor.
//!
//! Usage:
//!   old-faithful-extractor --epoch 1113 [--max-slots 1000] [--threads 8] [--subprefix historical/solana]

mod constants;
mod decoder_of;
mod parquet_sink;
mod s3_upload;
mod types;

use anyhow::{anyhow, Context, Result};
use dashmap::{DashMap, DashSet};
use jetstreamer_firehose::epochs::epoch_to_slot_range;
use jetstreamer_firehose::firehose::{
    firehose, BlockData, EntryData, FirehoseErrorContext, RewardsData, Stats, TransactionData,
};

type HandlerFut = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>,
            > + Send
            + 'static,
    >,
>;
use reqwest::Client;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{error, info};

use decoder_of::decode_jetstreamer_tx;
use parquet_sink::{EpochParquetBuffers, SealedPart};
use s3_upload::{upload_file_to_s3, S3Config};
use types::DecodedTxBatch;

struct Args {
    epoch: u64,
    max_slots: Option<u64>,
    threads: u64,
    flush_rows: usize,
    subprefix: String,
    no_s3: bool,
    pump_only: bool,
}

fn parse_args() -> Result<Args> {
    let argv: Vec<String> = std::env::args().collect();
    let mut epoch: Option<u64> = None;
    let mut max_slots: Option<u64> = None;
    let mut threads: u64 = 8;
    let mut flush_rows: usize = 200_000;
    let mut subprefix = "historical/solana".to_string();
    let mut no_s3 = false;
    let mut pump_only = false;

    let mut i = 1;
    while i < argv.len() {
        match argv[i].as_str() {
            "--epoch" if i + 1 < argv.len() => {
                epoch = Some(argv[i + 1].parse()?);
                i += 2;
            }
            "--max-slots" if i + 1 < argv.len() => {
                max_slots = Some(argv[i + 1].parse()?);
                i += 2;
            }
            "--threads" if i + 1 < argv.len() => {
                threads = argv[i + 1].parse()?;
                i += 2;
            }
            "--flush-rows" if i + 1 < argv.len() => {
                flush_rows = argv[i + 1].parse()?;
                i += 2;
            }
            "--subprefix" if i + 1 < argv.len() => {
                subprefix = argv[i + 1].clone();
                i += 2;
            }
            "--no-s3" => {
                no_s3 = true;
                i += 1;
            }
            "--pump-only" => {
                pump_only = true;
                i += 1;
            }
            _ => i += 1,
        }
    }

    Ok(Args {
        epoch: epoch.context("Missing --epoch <N>")?,
        max_slots,
        threads,
        flush_rows,
        subprefix,
        no_s3,
        pump_only,
    })
}

async fn run_s3_uploader(
    s3_cfg: Option<S3Config>,
    mut part_rx: mpsc::Receiver<SealedPart>,
    bytes_uploaded: Arc<AtomicU64>,
    files_uploaded: Arc<AtomicU64>,
) {
    let client = Client::builder()
        .timeout(Duration::from_secs(90))
        .build()
        .expect("s3 reqwest client");

    while let Some(part) = part_rx.recv().await {
        if let Some(cfg) = &s3_cfg {
            match upload_file_to_s3(&client, cfg, &part.local_path, &part.rel_s3_key).await {
                Ok((key, nbytes)) => {
                    bytes_uploaded.fetch_add(nbytes as u64, Ordering::Relaxed);
                    files_uploaded.fetch_add(1, Ordering::Relaxed);
                    info!(
                        "S3 uploaded {} ({} rows, {:.2} MB) -> s3://{}/{}",
                        part.table,
                        part.rows,
                        nbytes as f64 / (1024.0 * 1024.0),
                        cfg.bucket,
                        key
                    );
                    let _ = std::fs::remove_file(&part.local_path);
                }
                Err(e) => {
                    error!("S3 upload failed for {}: {}", part.rel_s3_key, e);
                }
            }
        } else {
            info!(
                "Local Parquet sealed (--no-s3): {} ({} rows) -> {:?}",
                part.table, part.rows, part.local_path
            );
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args = parse_args()?;
    let s3_cfg = if args.no_s3 {
        None
    } else {
        Some(S3Config::from_env().context("Missing AWS S3 env vars")?)
    };

    let (epoch_start, epoch_end_incl) = epoch_to_slot_range(args.epoch);
    let slot_end_excl = match args.max_slots {
        Some(n) => (epoch_start + n).min(epoch_end_incl + 1),
        None => epoch_end_incl + 1,
    };
    let total_slots = slot_end_excl - epoch_start;

    info!(
        "Starting Old Faithful extraction: epoch={} slots={}..{} ({} slots) threads={} pump_only={} subprefix={}",
        args.epoch, epoch_start, slot_end_excl, total_slots, args.threads, args.pump_only, args.subprefix
    );

    let tmp_dir = PathBuf::from(format!("/tmp/of_extract_e{}", args.epoch));
    let (batch_tx, mut batch_rx) = mpsc::channel::<DecodedTxBatch>(8192);
    let (part_tx, part_rx) = mpsc::channel::<SealedPart>(128);

    let bytes_uploaded = Arc::new(AtomicU64::new(0));
    let files_uploaded = Arc::new(AtomicU64::new(0));
    let uploader_handle = tokio::spawn(run_s3_uploader(
        s3_cfg,
        part_rx,
        bytes_uploaded.clone(),
        files_uploaded.clone(),
    ));

    let total_trades = Arc::new(AtomicU64::new(0));
    let total_creates = Arc::new(AtomicU64::new(0));
    let total_migrations = Arc::new(AtomicU64::new(0));
    let total_transfers = Arc::new(AtomicU64::new(0));
    let total_lp = Arc::new(AtomicU64::new(0));
    let total_failed = Arc::new(AtomicU64::new(0));

    let tt_c = total_trades.clone();
    let tc_c = total_creates.clone();
    let tm_c = total_migrations.clone();
    let ttr_c = total_transfers.clone();
    let tlp_c = total_lp.clone();
    let tf_c = total_failed.clone();
    let flush_rows = args.flush_rows;
    let subprefix = args.subprefix.clone();
    let epoch = args.epoch;

    let slot_block_times: Arc<DashMap<u64, i64>> = Arc::new(DashMap::new());
    let sbt_sink = slot_block_times.clone();

    let sink_handle = tokio::spawn(async move {
        let mut buffers = EpochParquetBuffers::new(tmp_dir, subprefix, epoch);
        let fill_bt = |bufs: &mut EpochParquetBuffers, sbt: &DashMap<u64, i64>| {
            for r in &mut bufs.trades {
                if r.block_time <= 0 {
                    if let Some(bt) = sbt.get(&r.slot) {
                        r.block_time = *bt;
                    }
                }
            }
            for r in &mut bufs.creates {
                if r.block_time <= 0 {
                    if let Some(bt) = sbt.get(&r.slot) {
                        r.block_time = *bt;
                    }
                }
            }
            for r in &mut bufs.migrations {
                if r.block_time <= 0 {
                    if let Some(bt) = sbt.get(&r.slot) {
                        r.block_time = *bt;
                    }
                }
            }
            for r in &mut bufs.token_transfers {
                if r.block_time <= 0 {
                    if let Some(bt) = sbt.get(&r.slot) {
                        r.block_time = *bt;
                    }
                }
            }
            for r in &mut bufs.liquidity_events {
                if r.block_time <= 0 {
                    if let Some(bt) = sbt.get(&r.slot) {
                        r.block_time = *bt;
                    }
                }
            }
            for r in &mut bufs.failed_txs {
                if r.block_time <= 0 {
                    if let Some(bt) = sbt.get(&r.slot) {
                        r.block_time = *bt;
                    }
                }
            }
        };

        while let Some(b) = batch_rx.recv().await {
            tt_c.fetch_add(b.trades.len() as u64, Ordering::Relaxed);
            tc_c.fetch_add(b.creates.len() as u64, Ordering::Relaxed);
            tm_c.fetch_add(b.migrations.len() as u64, Ordering::Relaxed);
            ttr_c.fetch_add(b.token_transfers.len() as u64, Ordering::Relaxed);
            tlp_c.fetch_add(b.liquidity_events.len() as u64, Ordering::Relaxed);
            tf_c.fetch_add(b.failed_txs.len() as u64, Ordering::Relaxed);

            buffers.trades.extend(b.trades);
            buffers.creates.extend(b.creates);
            buffers.migrations.extend(b.migrations);
            buffers.token_transfers.extend(b.token_transfers);
            buffers.liquidity_events.extend(b.liquidity_events);
            buffers.failed_txs.extend(b.failed_txs);

            if buffers.total_rows() >= flush_rows {
                fill_bt(&mut buffers, &sbt_sink);
                match buffers.flush_all() {
                    Ok(parts) => {
                        for p in parts {
                            let _ = part_tx.send(p).await;
                        }
                    }
                    Err(e) => error!("Parquet flush error: {}", e),
                }
            }
        }
        if buffers.total_rows() > 0 {
            fill_bt(&mut buffers, &sbt_sink);
            match buffers.flush_all() {
                Ok(parts) => {
                    for p in parts {
                        let _ = part_tx.send(p).await;
                    }
                }
                Err(e) => error!("Final parquet flush error: {}", e),
            }
        }
    });

    let created_mints: Arc<DashSet<String>> = Arc::new(DashSet::new());
    let tracked_mints: Arc<DashSet<String>> = Arc::new(DashSet::new());
    let blocks_seen = Arc::new(AtomicU64::new(0));
    let txs_seen = Arc::new(AtomicU64::new(0));
    let start = Instant::now();

    let sbt_block = slot_block_times.clone();
    let bs_block = blocks_seen.clone();
    let t_trades_prog = total_trades.clone();
    let on_block = move |_tid: usize, blk: BlockData| -> HandlerFut {
        let sbt = sbt_block.clone();
        let bs = bs_block.clone();
        let tt = t_trades_prog.clone();
        Box::pin(async move {
            if let BlockData::Block {
                slot, block_time, ..
            } = blk
            {
                if let Some(bt) = block_time {
                    sbt.insert(slot, bt);
                }
                let n = bs.fetch_add(1, Ordering::Relaxed) + 1;
                if n % 5_000 == 0 {
                    let elapsed = start.elapsed().as_secs_f64().max(1.0);
                    info!(
                        "Progress: {}/{} slots ({:.1}%) | {:.1} slots/s | trades={}",
                        n,
                        total_slots,
                        (n as f64 / total_slots as f64) * 100.0,
                        n as f64 / elapsed,
                        tt.load(Ordering::Relaxed)
                    );
                }
            }
            Ok(())
        })
    };

    let sbt_tx = slot_block_times.clone();
    let cm_tx = created_mints.clone();
    let tm_tx = tracked_mints.clone();
    let tx_cnt = txs_seen.clone();
    let b_tx = batch_tx.clone();
    let pump_only = args.pump_only;
    let on_tx = move |_tid: usize, tx: TransactionData| -> HandlerFut {
        let sbt = sbt_tx.clone();
        let cm = cm_tx.clone();
        let tm = tm_tx.clone();
        let tc = tx_cnt.clone();
        let ch = b_tx.clone();
        Box::pin(async move {
            tc.fetch_add(1, Ordering::Relaxed);
            let bt = sbt.get(&tx.slot).map(|v| *v).unwrap_or(0);
            if let Some(batch) = decode_jetstreamer_tx(&tx, bt, &cm, &tm, pump_only) {
                let _ = ch.send(batch).await;
            }
            Ok(())
        })
    };

    let no_entry: Option<fn(usize, EntryData) -> _> = None;
    let no_rewards: Option<fn(usize, RewardsData) -> _> = None;
    let no_error: Option<fn(usize, FirehoseErrorContext) -> _> = None;
    let no_stats: Option<jetstreamer_firehose::firehose::StatsTracking<fn(usize, Stats) -> _>> =
        None;

    let res = firehose(
        args.threads,
        false,
        false,
        None,
        epoch_start..slot_end_excl,
        Some(on_block),
        Some(on_tx),
        no_entry,
        no_rewards,
        no_error,
        no_stats,
        None,
    )
    .await;

    drop(batch_tx);
    sink_handle.await?;
    uploader_handle.await?;

    if let Err((e, err_slot)) = res {
        return Err(anyhow!("Firehose failed at slot {}: {:?}", err_slot, e));
    }

    let elapsed = start.elapsed().as_secs_f64();
    let summary = serde_json::json!({
        "epoch": args.epoch,
        "slots_requested": total_slots,
        "blocks_seen": blocks_seen.load(Ordering::Relaxed),
        "txs_seen": txs_seen.load(Ordering::Relaxed),
        "elapsed_sec": (elapsed * 10.0).round() / 10.0,
        "slots_per_sec": ((blocks_seen.load(Ordering::Relaxed) as f64 / elapsed.max(0.1)) * 10.0).round() / 10.0,
        "trades": total_trades.load(Ordering::Relaxed),
        "creates": total_creates.load(Ordering::Relaxed),
        "migrations": total_migrations.load(Ordering::Relaxed),
        "token_transfers": total_transfers.load(Ordering::Relaxed),
        "liquidity_events": total_lp.load(Ordering::Relaxed),
        "failed_txs": total_failed.load(Ordering::Relaxed),
        "s3_files_uploaded": files_uploaded.load(Ordering::Relaxed),
        "s3_mb_uploaded": ((bytes_uploaded.load(Ordering::Relaxed) as f64 / (1024.0 * 1024.0)) * 100.0).round() / 100.0,
    });
    println!("EXTRACTION_SUMMARY_JSON={}", summary);
    Ok(())
}
