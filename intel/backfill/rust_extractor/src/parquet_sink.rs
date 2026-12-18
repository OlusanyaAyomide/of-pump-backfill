//! Typed Arrow RecordBatch builders & zstd Parquet writer for the 6 historical Solana tables.
//! Schema matches `intel/collector/src/parquet_sink.rs` column-for-column.

use anyhow::{Context, Result};
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::constants::{COLLECTOR_VERSION, SCHEMA_VERSION};
use crate::types::*;

pub struct SealedPart {
    pub local_path: PathBuf,
    pub rel_s3_key: String,
    pub table: &'static str,
    pub rows: usize,
}

pub struct EpochParquetBuffers {
    pub tmp_dir: PathBuf,
    pub s3_subprefix: String,
    pub epoch: u64,
    pub part_seq: u32,
    pub trades: Vec<TradeRow>,
    pub creates: Vec<CreateRow>,
    pub migrations: Vec<MigrationRow>,
    pub token_transfers: Vec<TokenTransferRow>,
    pub liquidity_events: Vec<LiquidityEventRow>,
    pub failed_txs: Vec<FailedTxRow>,
}

impl EpochParquetBuffers {
    pub fn new(tmp_dir: PathBuf, s3_subprefix: String, epoch: u64) -> Self {
        Self {
            tmp_dir,
            s3_subprefix: s3_subprefix.trim_matches('/').to_string(),
            epoch,
            part_seq: 0,
            trades: Vec::with_capacity(65_536),
            creates: Vec::with_capacity(1_024),
            migrations: Vec::with_capacity(256),
            token_transfers: Vec::with_capacity(32_768),
            liquidity_events: Vec::with_capacity(2_048),
            failed_txs: Vec::with_capacity(65_536),
        }
    }

    pub fn total_rows(&self) -> usize {
        self.trades.len()
            + self.creates.len()
            + self.migrations.len()
            + self.token_transfers.len()
            + self.liquidity_events.len()
            + self.failed_txs.len()
    }

    pub fn flush_all(&mut self) -> Result<Vec<SealedPart>> {
        self.part_seq += 1;
        let seq = self.part_seq;
        let mut sealed = Vec::new();

        if !self.trades.is_empty() {
            let rows = std::mem::take(&mut self.trades);
            let n = rows.len();
            let batch = build_trades_batch(&rows)?;
            sealed.push(write_part(&self.tmp_dir, &self.s3_subprefix, "trades", self.epoch, seq, batch, n)?);
        }
        if !self.creates.is_empty() {
            let rows = std::mem::take(&mut self.creates);
            let n = rows.len();
            let batch = build_creates_batch(&rows)?;
            sealed.push(write_part(&self.tmp_dir, &self.s3_subprefix, "creates", self.epoch, seq, batch, n)?);
        }
        if !self.migrations.is_empty() {
            let rows = std::mem::take(&mut self.migrations);
            let n = rows.len();
            let batch = build_migrations_batch(&rows)?;
            sealed.push(write_part(&self.tmp_dir, &self.s3_subprefix, "migrations", self.epoch, seq, batch, n)?);
        }
        if !self.token_transfers.is_empty() {
            let rows = std::mem::take(&mut self.token_transfers);
            let n = rows.len();
            let batch = build_transfers_batch(&rows)?;
            sealed.push(write_part(&self.tmp_dir, &self.s3_subprefix, "token_transfers", self.epoch, seq, batch, n)?);
        }
        if !self.liquidity_events.is_empty() {
            let rows = std::mem::take(&mut self.liquidity_events);
            let n = rows.len();
            let batch = build_liquidity_batch(&rows)?;
            sealed.push(write_part(&self.tmp_dir, &self.s3_subprefix, "liquidity_events", self.epoch, seq, batch, n)?);
        }
        if !self.failed_txs.is_empty() {
            let rows = std::mem::take(&mut self.failed_txs);
            let n = rows.len();
            let batch = build_failed_txs_batch(&rows)?;
            sealed.push(write_part(&self.tmp_dir, &self.s3_subprefix, "failed_txs", self.epoch, seq, batch, n)?);
        }

        Ok(sealed)
    }
}

fn write_part(
    tmp_dir: &Path,
    s3_subprefix: &str,
    table: &'static str,
    epoch: u64,
    seq: u32,
    batch: RecordBatch,
    rows: usize,
) -> Result<SealedPart> {
    let rel_s3_key = format!(
        "{}/{}/epoch={}/part_{:05}.parquet",
        s3_subprefix, table, epoch, seq
    );
    let local_path = tmp_dir.join(format!("{}_e{}_p{:05}.parquet", table, epoch, seq));
    std::fs::create_dir_all(tmp_dir)?;

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .build();
    let file = File::create(&local_path)
        .with_context(|| format!("Failed creating {:?}", local_path))?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
    writer.write(&batch)?;
    writer.close()?;

    Ok(SealedPart {
        local_path,
        rel_s3_key,
        table,
        rows,
    })
}

fn build_trades_batch(rows: &[TradeRow]) -> Result<RecordBatch> {
    let n = rows.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("signature", DataType::Utf8, false),
        Field::new("slot", DataType::UInt64, false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("ix_index", DataType::UInt16, false),
        Field::new("inner_ix_index", DataType::Int16, false),
        Field::new("block_time", DataType::Int64, false),
        Field::new("received_at_ms", DataType::Int64, false),
        Field::new("commitment", DataType::Utf8, false),
        Field::new("tx_version", DataType::Int8, false),
        Field::new("venue", DataType::Utf8, false),
        Field::new("pool_address", DataType::Utf8, false),
        Field::new("program_ids", DataType::Utf8, false),
        Field::new("fee_accounts", DataType::Utf8, false),
        Field::new("trader", DataType::Utf8, false),
        Field::new("signer", DataType::Utf8, false),
        Field::new("mint", DataType::Utf8, false),
        Field::new("is_buy", DataType::Boolean, false),
        Field::new("leg_sol_lamports", DataType::UInt64, false),
        Field::new("leg_token_raw", DataType::UInt64, false),
        Field::new("trader_net_sol_lamports", DataType::Int64, false),
        Field::new("token_decimals", DataType::UInt8, false),
        Field::new("is_left_censored", DataType::Boolean, false),
        Field::new("post_sol_reserve", DataType::UInt64, false),
        Field::new("post_token_reserve", DataType::UInt64, false),
        Field::new("virtual_sol_reserve", DataType::UInt64, false),
        Field::new("virtual_token_reserve", DataType::UInt64, false),
        Field::new("dlmm_active_bin_id", DataType::Int32, true),
        Field::new("dlmm_bin_step", DataType::UInt16, true),
        Field::new("protocol_fee_bps", DataType::UInt16, false),
        Field::new("lp_fee_bps", DataType::UInt16, false),
        Field::new("creator_fee_bps", DataType::UInt16, false),
        Field::new("tx_fee_lamports", DataType::UInt64, false),
        Field::new("priority_fee_lamports", DataType::UInt64, false),
        Field::new("jito_tip_lamports", DataType::UInt64, false),
        Field::new("compute_units", DataType::UInt64, false),
        Field::new("slippage_limit_raw", DataType::UInt64, true),
        Field::new("raw_event_bytes", DataType::Binary, false),
        Field::new("schema_version", DataType::Int32, false),
        Field::new("collector_version", DataType::Utf8, false),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.signature.as_str()))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.slot))),
        Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.tx_index))),
        Arc::new(UInt16Array::from_iter_values(rows.iter().map(|r| r.ix_index))),
        Arc::new(Int16Array::from_iter_values(rows.iter().map(|r| r.inner_ix_index))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.block_time))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.received_at_ms))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.commitment.as_str()))),
        Arc::new(Int8Array::from_iter_values(rows.iter().map(|r| r.tx_version))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.venue.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.pool_address.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.program_ids.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.fee_accounts.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.trader.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.signer.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.mint.as_str()))),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.is_buy)))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.leg_sol_lamports))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.leg_token_raw))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.trader_net_sol_lamports))),
        Arc::new(UInt8Array::from_iter_values(rows.iter().map(|r| r.token_decimals))),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.is_left_censored)))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.post_sol_reserve))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.post_token_reserve))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.virtual_sol_reserve))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.virtual_token_reserve))),
        Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.dlmm_active_bin_id))),
        Arc::new(UInt16Array::from_iter(rows.iter().map(|r| r.dlmm_bin_step))),
        Arc::new(UInt16Array::from_iter_values(rows.iter().map(|r| r.protocol_fee_bps))),
        Arc::new(UInt16Array::from_iter_values(rows.iter().map(|r| r.lp_fee_bps))),
        Arc::new(UInt16Array::from_iter_values(rows.iter().map(|r| r.creator_fee_bps))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.tx_fee_lamports))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.priority_fee_lamports))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.jito_tip_lamports))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.compute_units))),
        Arc::new(UInt64Array::from_iter(rows.iter().map(|r| r.slippage_limit_raw))),
        Arc::new(BinaryArray::from_iter_values(rows.iter().map(|r| r.raw_event_bytes.as_slice()))),
        Arc::new(Int32Array::from(vec![SCHEMA_VERSION; n])),
        Arc::new(StringArray::from(vec![COLLECTOR_VERSION; n])),
    ];
    Ok(RecordBatch::try_new(schema, cols)?)
}

fn build_creates_batch(rows: &[CreateRow]) -> Result<RecordBatch> {
    let n = rows.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("signature", DataType::Utf8, false),
        Field::new("slot", DataType::UInt64, false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("block_time", DataType::Int64, false),
        Field::new("received_at_ms", DataType::Int64, false),
        Field::new("venue", DataType::Utf8, false),
        Field::new("mint", DataType::Utf8, false),
        Field::new("creator", DataType::Utf8, false),
        Field::new("bonding_curve", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("uri", DataType::Utf8, false),
        Field::new("initial_buy_sol_lamports", DataType::UInt64, false),
        Field::new("initial_buy_token_raw", DataType::UInt64, false),
        Field::new("is_token_2022", DataType::Boolean, false),
        Field::new("mint_authority_present", DataType::Boolean, false),
        Field::new("freeze_authority_present", DataType::Boolean, false),
        Field::new("tx_fee_lamports", DataType::UInt64, false),
        Field::new("priority_fee_lamports", DataType::UInt64, false),
        Field::new("jito_tip_lamports", DataType::UInt64, false),
        Field::new("raw_event_bytes", DataType::Binary, false),
        Field::new("schema_version", DataType::Int32, false),
        Field::new("collector_version", DataType::Utf8, false),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.signature.as_str()))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.slot))),
        Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.tx_index))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.block_time))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.received_at_ms))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.venue.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.mint.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.creator.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.bonding_curve.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.name.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.symbol.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.uri.as_str()))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.initial_buy_sol_lamports))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.initial_buy_token_raw))),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.is_token_2022)))),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.mint_authority_present)))),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.freeze_authority_present)))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.tx_fee_lamports))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.priority_fee_lamports))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.jito_tip_lamports))),
        Arc::new(BinaryArray::from_iter_values(rows.iter().map(|r| r.raw_event_bytes.as_slice()))),
        Arc::new(Int32Array::from(vec![SCHEMA_VERSION; n])),
        Arc::new(StringArray::from(vec![COLLECTOR_VERSION; n])),
    ];
    Ok(RecordBatch::try_new(schema, cols)?)
}

fn build_migrations_batch(rows: &[MigrationRow]) -> Result<RecordBatch> {
    let n = rows.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("signature", DataType::Utf8, false),
        Field::new("slot", DataType::UInt64, false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("block_time", DataType::Int64, false),
        Field::new("received_at_ms", DataType::Int64, false),
        Field::new("mint", DataType::Utf8, false),
        Field::new("from_venue", DataType::Utf8, false),
        Field::new("to_venue", DataType::Utf8, false),
        Field::new("pool_address", DataType::Utf8, false),
        Field::new("initial_sol_liquidity", DataType::UInt64, false),
        Field::new("initial_token_liquidity", DataType::UInt64, false),
        Field::new("schema_version", DataType::Int32, false),
        Field::new("collector_version", DataType::Utf8, false),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.signature.as_str()))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.slot))),
        Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.tx_index))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.block_time))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.received_at_ms))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.mint.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.from_venue.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.to_venue.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.pool_address.as_str()))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.initial_sol_liquidity))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.initial_token_liquidity))),
        Arc::new(Int32Array::from(vec![SCHEMA_VERSION; n])),
        Arc::new(StringArray::from(vec![COLLECTOR_VERSION; n])),
    ];
    Ok(RecordBatch::try_new(schema, cols)?)
}

fn build_transfers_batch(rows: &[TokenTransferRow]) -> Result<RecordBatch> {
    let n = rows.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("signature", DataType::Utf8, false),
        Field::new("slot", DataType::UInt64, false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("ix_index", DataType::UInt16, false),
        Field::new("inner_ix_index", DataType::Int16, false),
        Field::new("block_time", DataType::Int64, false),
        Field::new("received_at_ms", DataType::Int64, false),
        Field::new("mint", DataType::Utf8, false),
        Field::new("from_owner", DataType::Utf8, false),
        Field::new("to_owner", DataType::Utf8, false),
        Field::new("amount_raw", DataType::UInt64, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("is_swap_tx", DataType::Boolean, false),
        Field::new("schema_version", DataType::Int32, false),
        Field::new("collector_version", DataType::Utf8, false),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.signature.as_str()))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.slot))),
        Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.tx_index))),
        Arc::new(UInt16Array::from_iter_values(rows.iter().map(|r| r.ix_index))),
        Arc::new(Int16Array::from_iter_values(rows.iter().map(|r| r.inner_ix_index))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.block_time))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.received_at_ms))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.mint.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.from_owner.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.to_owner.as_str()))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.amount_raw))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.kind.as_str()))),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.is_swap_tx)))),
        Arc::new(Int32Array::from(vec![SCHEMA_VERSION; n])),
        Arc::new(StringArray::from(vec![COLLECTOR_VERSION; n])),
    ];
    Ok(RecordBatch::try_new(schema, cols)?)
}

fn build_liquidity_batch(rows: &[LiquidityEventRow]) -> Result<RecordBatch> {
    let n = rows.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("signature", DataType::Utf8, false),
        Field::new("slot", DataType::UInt64, false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("ix_index", DataType::UInt16, false),
        Field::new("inner_ix_index", DataType::Int16, false),
        Field::new("block_time", DataType::Int64, false),
        Field::new("received_at_ms", DataType::Int64, false),
        Field::new("venue", DataType::Utf8, false),
        Field::new("mint", DataType::Utf8, false),
        Field::new("pool_address", DataType::Utf8, false),
        Field::new("actor", DataType::Utf8, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("sol_delta_lamports", DataType::Int64, false),
        Field::new("token_delta_raw", DataType::Int64, false),
        Field::new("post_sol_reserve", DataType::UInt64, false),
        Field::new("post_token_reserve", DataType::UInt64, false),
        Field::new("schema_version", DataType::Int32, false),
        Field::new("collector_version", DataType::Utf8, false),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.signature.as_str()))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.slot))),
        Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.tx_index))),
        Arc::new(UInt16Array::from_iter_values(rows.iter().map(|r| r.ix_index))),
        Arc::new(Int16Array::from_iter_values(rows.iter().map(|r| r.inner_ix_index))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.block_time))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.received_at_ms))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.venue.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.mint.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.pool_address.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.actor.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.kind.as_str()))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.sol_delta_lamports))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.token_delta_raw))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.post_sol_reserve))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.post_token_reserve))),
        Arc::new(Int32Array::from(vec![SCHEMA_VERSION; n])),
        Arc::new(StringArray::from(vec![COLLECTOR_VERSION; n])),
    ];
    Ok(RecordBatch::try_new(schema, cols)?)
}

fn build_failed_txs_batch(rows: &[FailedTxRow]) -> Result<RecordBatch> {
    let n = rows.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("signature", DataType::Utf8, false),
        Field::new("slot", DataType::UInt64, false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("block_time", DataType::Int64, false),
        Field::new("received_at_ms", DataType::Int64, false),
        Field::new("venue", DataType::Utf8, false),
        Field::new("mint", DataType::Utf8, true),
        Field::new("signer", DataType::Utf8, false),
        Field::new("err_code", DataType::Utf8, false),
        Field::new("tx_fee_lamports", DataType::UInt64, false),
        Field::new("priority_fee_lamports", DataType::UInt64, false),
        Field::new("jito_tip_lamports", DataType::UInt64, false),
        Field::new("compute_units", DataType::UInt64, false),
        Field::new("is_buy", DataType::Boolean, true),
        Field::new("amount_lamports", DataType::UInt64, true),
        Field::new("slippage_limit_raw", DataType::UInt64, true),
        Field::new("program_ids", DataType::Utf8, false),
        Field::new("schema_version", DataType::Int32, false),
        Field::new("collector_version", DataType::Utf8, false),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.signature.as_str()))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.slot))),
        Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.tx_index))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.block_time))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.received_at_ms))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.venue.as_str()))),
        Arc::new(StringArray::from_iter(rows.iter().map(|r| r.mint.as_deref()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.signer.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.err_code.as_str()))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.tx_fee_lamports))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.priority_fee_lamports))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.jito_tip_lamports))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.compute_units))),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| r.is_buy))),
        Arc::new(UInt64Array::from_iter(rows.iter().map(|r| r.amount_lamports))),
        Arc::new(UInt64Array::from_iter(rows.iter().map(|r| r.slippage_limit_raw))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.program_ids.as_str()))),
        Arc::new(Int32Array::from(vec![SCHEMA_VERSION; n])),
        Arc::new(StringArray::from(vec![COLLECTOR_VERSION; n])),
    ];
    Ok(RecordBatch::try_new(schema, cols)?)
}
