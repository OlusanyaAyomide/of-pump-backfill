//! Typed rows for the 6 on-chain historical tables (100% schema parity with live collector).

#[derive(Debug, Clone)]
pub struct TradeRow {
    pub signature: String,
    pub slot: u64,
    pub tx_index: u32,
    pub ix_index: u16,
    pub inner_ix_index: i16,
    pub block_time: i64,
    pub received_at_ms: i64,
    pub commitment: String,
    pub tx_version: i8,
    pub venue: String,
    pub pool_address: String,
    pub program_ids: String,
    pub fee_accounts: String,
    pub trader: String,
    pub signer: String,
    pub mint: String,
    pub is_buy: bool,
    pub leg_sol_lamports: u64,
    pub leg_token_raw: u64,
    pub trader_net_sol_lamports: i64,
    pub token_decimals: u8,
    pub is_left_censored: bool,
    pub post_sol_reserve: u64,
    pub post_token_reserve: u64,
    pub virtual_sol_reserve: u64,
    pub virtual_token_reserve: u64,
    pub dlmm_active_bin_id: Option<i32>,
    pub dlmm_bin_step: Option<u16>,
    pub protocol_fee_bps: u16,
    pub lp_fee_bps: u16,
    pub creator_fee_bps: u16,
    pub tx_fee_lamports: u64,
    pub priority_fee_lamports: u64,
    pub jito_tip_lamports: u64,
    pub compute_units: u64,
    pub slippage_limit_raw: Option<u64>,
    pub raw_event_bytes: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct CreateRow {
    pub signature: String,
    pub slot: u64,
    pub tx_index: u32,
    pub block_time: i64,
    pub received_at_ms: i64,
    pub venue: String,
    pub mint: String,
    pub creator: String,
    pub bonding_curve: String,
    pub name: String,
    pub symbol: String,
    pub uri: String,
    pub initial_buy_sol_lamports: u64,
    pub initial_buy_token_raw: u64,
    pub is_token_2022: bool,
    pub mint_authority_present: bool,
    pub freeze_authority_present: bool,
    pub tx_fee_lamports: u64,
    pub priority_fee_lamports: u64,
    pub jito_tip_lamports: u64,
    pub raw_event_bytes: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct MigrationRow {
    pub signature: String,
    pub slot: u64,
    pub tx_index: u32,
    pub block_time: i64,
    pub received_at_ms: i64,
    pub mint: String,
    pub from_venue: String,
    pub to_venue: String,
    pub pool_address: String,
    pub initial_sol_liquidity: u64,
    pub initial_token_liquidity: u64,
}

#[derive(Debug, Clone)]
pub struct TokenTransferRow {
    pub signature: String,
    pub slot: u64,
    pub tx_index: u32,
    pub ix_index: u16,
    pub inner_ix_index: i16,
    pub block_time: i64,
    pub received_at_ms: i64,
    pub mint: String,
    pub from_owner: String,
    pub to_owner: String,
    pub amount_raw: u64,
    pub kind: String,
    pub is_swap_tx: bool,
}

#[derive(Debug, Clone)]
pub struct LiquidityEventRow {
    pub signature: String,
    pub slot: u64,
    pub tx_index: u32,
    pub ix_index: u16,
    pub inner_ix_index: i16,
    pub block_time: i64,
    pub received_at_ms: i64,
    pub venue: String,
    pub mint: String,
    pub pool_address: String,
    pub actor: String,
    pub kind: String,
    pub sol_delta_lamports: i64,
    pub token_delta_raw: i64,
    pub post_sol_reserve: u64,
    pub post_token_reserve: u64,
}

#[derive(Debug, Clone)]
pub struct FailedTxRow {
    pub signature: String,
    pub slot: u64,
    pub tx_index: u32,
    pub block_time: i64,
    pub received_at_ms: i64,
    pub venue: String,
    pub mint: Option<String>,
    pub signer: String,
    pub err_code: String,
    pub tx_fee_lamports: u64,
    pub priority_fee_lamports: u64,
    pub jito_tip_lamports: u64,
    pub compute_units: u64,
    pub is_buy: Option<bool>,
    pub amount_lamports: Option<u64>,
    pub slippage_limit_raw: Option<u64>,
    pub program_ids: String,
}

#[derive(Debug, Default)]
pub struct DecodedTxBatch {
    pub trades: Vec<TradeRow>,
    pub creates: Vec<CreateRow>,
    pub migrations: Vec<MigrationRow>,
    pub token_transfers: Vec<TokenTransferRow>,
    pub liquidity_events: Vec<LiquidityEventRow>,
    pub failed_txs: Vec<FailedTxRow>,
}

impl DecodedTxBatch {
    pub fn is_empty(&self) -> bool {
        self.trades.is_empty()
            && self.creates.is_empty()
            && self.migrations.is_empty()
            && self.token_transfers.is_empty()
            && self.liquidity_events.is_empty()
            && self.failed_txs.is_empty()
    }
}
