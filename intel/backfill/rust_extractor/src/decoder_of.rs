//! Jetstreamer `TransactionData` decoder -> 6 historical Parquet tables (exact parity with live collector).

use base64::Engine as _;
use dashmap::DashSet;
use jetstreamer_firehose::firehose::TransactionData;
use solana_message::{compiled_instruction::CompiledInstruction, VersionedMessage};
use solana_transaction_status::TransactionStatusMeta;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use crate::constants::*;
use crate::types::*;

#[derive(Debug, Clone)]
struct TokenAcctMeta {
    mint: String,
    owner: String,
    decimals: u8,
    pre_raw: u64,
    post_raw: u64,
}

fn read_u64_le(b: &[u8], off: usize) -> Option<u64> {
    let slice: [u8; 8] = b.get(off..off + 8)?.try_into().ok()?;
    Some(u64::from_le_bytes(slice))
}

fn read_i64_le(b: &[u8], off: usize) -> Option<i64> {
    let slice: [u8; 8] = b.get(off..off + 8)?.try_into().ok()?;
    Some(i64::from_le_bytes(slice))
}

fn read_u32_le(b: &[u8], off: usize) -> Option<u32> {
    let slice: [u8; 4] = b.get(off..off + 4)?.try_into().ok()?;
    Some(u32::from_le_bytes(slice))
}

fn read_pubkey_b58(b: &[u8], off: usize) -> Option<String> {
    let slice = b.get(off..off + 32)?;
    Some(bs58::encode(slice).into_string())
}

fn read_borsh_string(b: &[u8], off: usize) -> Option<(String, usize)> {
    let len = read_u32_le(b, off)? as usize;
    let start = off + 4;
    let end = start.checked_add(len)?;
    let s = String::from_utf8_lossy(b.get(start..end)?).into_owned();
    Some((s, end))
}

fn is_excluded_quote_mint(mint: &str) -> bool {
    EXCLUDED_QUOTE_MINTS.contains(&mint)
}

fn is_tracked_mint(mint: &str, tracked_mints: &DashSet<String>) -> bool {
    !is_excluded_quote_mint(mint) && (tracked_mints.contains(mint) || mint.ends_with("pump"))
}

fn track_mint(mint: &str, tracked_mints: &DashSet<String>) {
    if !mint.is_empty() && !is_excluded_quote_mint(mint) {
        tracked_mints.insert(mint.to_string());
    }
}

fn extract_keys_and_ixs<'a>(
    tx: &'a TransactionData,
) -> (Vec<String>, &'a [CompiledInstruction], i8, usize) {
    let num_sigs = tx.transaction.signatures.len().max(1);
    let (static_keys, ixs, tx_version) = match &tx.transaction.message {
        VersionedMessage::Legacy(m) => (&m.account_keys, m.instructions.as_slice(), -1i8),
        VersionedMessage::V0(m) => (&m.account_keys, m.instructions.as_slice(), 0i8),
        VersionedMessage::V1(m) => (&m.account_keys, m.instructions.as_slice(), 1i8),
    };
    let meta = &tx.transaction_status_meta;
    let mut keys = Vec::with_capacity(
        static_keys.len()
            + meta.loaded_addresses.writable.len()
            + meta.loaded_addresses.readonly.len(),
    );
    for k in static_keys {
        keys.push(k.to_string());
    }
    for k in &meta.loaded_addresses.writable {
        keys.push(k.to_string());
    }
    for k in &meta.loaded_addresses.readonly {
        keys.push(k.to_string());
    }
    (keys, ixs, tx_version, num_sigs)
}

fn build_token_acct_map(meta: &TransactionStatusMeta) -> HashMap<u32, TokenAcctMeta> {
    let mut map: HashMap<u32, TokenAcctMeta> = HashMap::new();
    if let Some(pre) = &meta.pre_token_balances {
        for tb in pre {
            let amt = tb.ui_token_amount.amount.parse::<u64>().unwrap_or(0);
            map.insert(
                tb.account_index as u32,
                TokenAcctMeta {
                    mint: tb.mint.clone(),
                    owner: tb.owner.clone(),
                    decimals: tb.ui_token_amount.decimals,
                    pre_raw: amt,
                    post_raw: 0,
                },
            );
        }
    }
    if let Some(post) = &meta.post_token_balances {
        for tb in post {
            let amt = tb.ui_token_amount.amount.parse::<u64>().unwrap_or(0);
            map.entry(tb.account_index as u32)
                .and_modify(|e| {
                    e.post_raw = amt;
                    if e.owner.is_empty() && !tb.owner.is_empty() {
                        e.owner = tb.owner.clone();
                    }
                    if e.mint.is_empty() && !tb.mint.is_empty() {
                        e.mint = tb.mint.clone();
                    }
                })
                .or_insert(TokenAcctMeta {
                    mint: tb.mint.clone(),
                    owner: tb.owner.clone(),
                    decimals: tb.ui_token_amount.decimals,
                    pre_raw: 0,
                    post_raw: amt,
                });
        }
    }
    map
}

fn compute_owner_net_sol_delta(
    owner: &str,
    keys: &[String],
    meta: &TransactionStatusMeta,
    token_accts: &HashMap<u32, TokenAcctMeta>,
) -> i64 {
    let mut delta: i64 = 0;
    for (i, k) in keys.iter().enumerate() {
        if k == owner {
            let pre = *meta.pre_balances.get(i).unwrap_or(&0) as i64;
            let post = *meta.post_balances.get(i).unwrap_or(&0) as i64;
            delta = delta.saturating_add(post - pre);
        }
    }
    for ta in token_accts.values() {
        if ta.owner == owner && ta.mint == WSOL_MINT {
            delta = delta.saturating_add(ta.post_raw as i64 - ta.pre_raw as i64);
        }
    }
    delta
}

fn compute_jito_tip(keys: &[String], meta: &TransactionStatusMeta) -> u64 {
    let mut tip = 0u64;
    for (i, k) in keys.iter().enumerate() {
        if JITO_TIP_ACCOUNTS.contains(&k.as_str()) {
            let pre = *meta.pre_balances.get(i).unwrap_or(&0);
            let post = *meta.post_balances.get(i).unwrap_or(&0);
            if post > pre {
                tip = tip.saturating_add(post - pre);
            }
        }
    }
    tip
}

fn extract_fee_accounts(keys: &[String]) -> String {
    let mut found = Vec::new();
    for (pk, label) in KNOWN_FEE_ACCOUNTS {
        if keys.iter().any(|k| k == pk) {
            found.push(label);
        }
    }
    found.join(",")
}

fn extract_program_ids_and_prio_fee(
    ixs: &[CompiledInstruction],
    keys: &[String],
    meta: &TransactionStatusMeta,
    num_sigs: usize,
) -> (String, u64) {
    let mut progs: Vec<String> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    let mut cu_price: Option<u64> = None;
    let mut cu_limit: Option<u64> = None;

    for ix in ixs {
        if let Some(prog) = keys.get(ix.program_id_index as usize) {
            if seen.insert(prog.as_str()) {
                progs.push(prog.clone());
            }
            if prog == COMPUTE_BUDGET_ID {
                match ix.data.first().copied() {
                    Some(2) if ix.data.len() >= 5 => cu_limit = read_u32_le(&ix.data, 1).map(|v| v as u64),
                    Some(3) if ix.data.len() >= 9 => cu_price = read_u64_le(&ix.data, 1),
                    _ => {}
                }
            }
        }
    }
    if let Some(inners) = &meta.inner_instructions {
        for grp in inners {
            for ix in &grp.instructions {
                if let Some(prog) = keys.get(ix.instruction.program_id_index as usize) {
                    if seen.insert(prog.as_str()) {
                        progs.push(prog.clone());
                    }
                }
            }
        }
    }

    let base_fee = (num_sigs as u64).saturating_mul(5_000);
    let prio_from_total = meta.fee.saturating_sub(base_fee);
    let _ = (cu_price, cu_limit);
    (progs.join(","), prio_from_total)
}

fn extract_program_data_events(logs: &[String]) -> Vec<(String, Vec<u8>)> {
    let mut stack: Vec<String> = Vec::new();
    let mut events = Vec::new();
    for line in logs {
        if let Some(idx) = line.find(" invoke [") {
            if let Some(prog) = line.get(8..idx) {
                stack.push(prog.to_string());
            }
        } else if line.ends_with(" success") || line.contains(" failed:") {
            stack.pop();
        } else if let Some(b64) = line.strip_prefix("Program data: ") {
            if let Some(prog) = stack.last() {
                if let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64.trim()) {
                    if raw.len() >= 8 {
                        events.push((prog.clone(), raw));
                    }
                }
            }
        }
    }
    events
}

struct ProgramKeyBytes {
    pumpfun: [u8; 32],
    pumpswap: [u8; 32],
    dlmm: [u8; 32],
    damm_v2: [u8; 32],
    spl_token: [u8; 32],
    token_2022: [u8; 32],
}

fn decode_pk32(s: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    let n = bs58::decode(s).onto(&mut out).expect("valid base58 pubkey");
    assert_eq!(n, 32, "pubkey must be 32 bytes: {s}");
    out
}

fn program_key_bytes() -> &'static ProgramKeyBytes {
    static CACHE: OnceLock<ProgramKeyBytes> = OnceLock::new();
    CACHE.get_or_init(|| ProgramKeyBytes {
        pumpfun: decode_pk32(PUMPFUN_ID),
        pumpswap: decode_pk32(PUMPSWAP_ID),
        dlmm: decode_pk32(METEORA_DLMM_ID),
        damm_v2: decode_pk32(METEORA_DAMM_V2_ID),
        spl_token: decode_pk32(SPL_TOKEN_ID),
        token_2022: decode_pk32(TOKEN_2022_ID),
    })
}

/// Fast pre-filter + full decode of one Jetstreamer TransactionData.
pub fn decode_jetstreamer_tx(
    tx: &TransactionData,
    block_time: i64,
    created_mints: &DashSet<String>,
    tracked_mints: &DashSet<String>,
    pump_only: bool,
) -> Option<DecodedTxBatch> {
    if tx.is_vote {
        return None;
    }

    // Zero-allocation raw 32-byte Pubkey scan BEFORE any base58 encoding or Vec<String> allocation.
    let pk = program_key_bytes();
    let static_keys = match &tx.transaction.message {
        VersionedMessage::Legacy(m) => m.account_keys.as_slice(),
        VersionedMessage::V0(m) => m.account_keys.as_slice(),
        VersionedMessage::V1(m) => m.account_keys.as_slice(),
    };
    let meta = &tx.transaction_status_meta;

    let mut touches_pumpfun = false;
    let mut touches_pumpswap = false;
    let mut touches_dlmm = false;
    let mut touches_damm_v2 = false;
    let mut touches_spl = false;

    for k in static_keys
        .iter()
        .chain(meta.loaded_addresses.writable.iter())
        .chain(meta.loaded_addresses.readonly.iter())
    {
        let b = k.as_array();
        if *b == pk.pumpfun {
            touches_pumpfun = true;
        } else if *b == pk.pumpswap {
            touches_pumpswap = true;
        } else if !pump_only && *b == pk.dlmm {
            touches_dlmm = true;
        } else if !pump_only && *b == pk.damm_v2 {
            touches_damm_v2 = true;
        } else if *b == pk.spl_token || *b == pk.token_2022 {
            touches_spl = true;
        }
    }

    let touches_tracked_dex = touches_pumpfun || touches_pumpswap || touches_dlmm || touches_damm_v2;
    if !touches_tracked_dex && !touches_spl {
        return None;
    }

    // Fast path for non-DEX SPL txs: bail BEFORE base58-encoding all account keys if failed or no tracked/...pump mint
    if !touches_tracked_dex {
        if meta.status.is_err() {
            return None;
        }
        let has_tracked = meta
            .post_token_balances
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .any(|tb| is_tracked_mint(&tb.mint, tracked_mints))
            || meta
                .pre_token_balances
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .any(|tb| is_tracked_mint(&tb.mint, tracked_mints));
        if !has_tracked {
            return None;
        }
    }

    let (keys, ixs, tx_version, num_sigs) = extract_keys_and_ixs(tx);
    let slot = tx.slot;
    let tx_index = tx.transaction_slot_index as u32;
    let signature = tx.signature.to_string();
    let signer = keys.first().cloned().unwrap_or_default();

    let mut out = DecodedTxBatch::default();
    let (program_ids, priority_fee_lamports) =
        extract_program_ids_and_prio_fee(ixs, &keys, meta, num_sigs);
    let jito_tip_lamports = compute_jito_tip(&keys, meta);
    let fee_accounts = extract_fee_accounts(&keys);
    let compute_units = meta.compute_units_consumed.unwrap_or(0);
    let tx_fee_lamports = meta.fee;

    // 1. Failed DEX transactions
    if let Err(err) = &meta.status {
        if touches_tracked_dex {
            let venue = if touches_pumpfun {
                "pumpfun"
            } else if touches_pumpswap {
                "pumpswap"
            } else if touches_damm_v2 {
                "meteora_damm_v2"
            } else {
                "meteora_dlmm"
            };
            let (is_buy, amount_lamports, slippage_limit_raw, fail_mint) =
                parse_failed_tx_intent(ixs, &keys, meta);
            out.failed_txs.push(FailedTxRow {
                signature,
                slot,
                tx_index,
                block_time,
                received_at_ms: 0, // Historical archive — no live receive lag
                venue: venue.to_string(),
                mint: fail_mint,
                signer,
                err_code: format!("{:?}", err),
                tx_fee_lamports,
                priority_fee_lamports,
                jito_tip_lamports,
                compute_units,
                is_buy,
                amount_lamports,
                slippage_limit_raw,
                program_ids,
            });
            return Some(out);
        }
        return None;
    }

    let logs = meta.log_messages.as_deref().unwrap_or(&[]);
    let token_accts = build_token_acct_map(meta);
    let events = if touches_pumpfun || touches_pumpswap {
        extract_program_data_events(logs)
    } else {
        Vec::new()
    };

    let mut create_event_indices: HashMap<String, usize> = HashMap::new();
    let mut pf_seq: u16 = 0;
    let mut ps_seq: u16 = 0;

    // 2. pump.fun & PumpSwap Anchor events
    for (prog, raw) in &events {
        let Some(disc): Option<[u8; 8]> = raw.get(0..8).and_then(|s| s.try_into().ok()) else {
            continue;
        };
        if prog == PUMPFUN_ID {
            if disc == PUMPFUN_CREATE_EVENT_DISC {
                if let Some(mut cr) = decode_pumpfun_create(
                    raw,
                    &signature,
                    slot,
                    tx_index,
                    block_time,
                    &keys,
                    tx_fee_lamports,
                    priority_fee_lamports,
                    jito_tip_lamports,
                ) {
                    cr.mint_authority_present =
                        !logs.iter().any(|l| l.contains("Instruction: SetAuthority"));
                    created_mints.insert(cr.mint.clone());
                    track_mint(&cr.mint, tracked_mints);
                    create_event_indices.insert(cr.mint.clone(), out.creates.len());
                    out.creates.push(cr);
                }
            } else if disc == PUMPFUN_TRADE_EVENT_DISC {
                if let Some(tr) = decode_pumpfun_trade(
                    raw,
                    &signature,
                    slot,
                    tx_index,
                    pf_seq,
                    block_time,
                    tx_version,
                    &program_ids,
                    &fee_accounts,
                    &signer,
                    &keys,
                    meta,
                    &token_accts,
                    created_mints,
                    tx_fee_lamports,
                    priority_fee_lamports,
                    jito_tip_lamports,
                    compute_units,
                ) {
                    pf_seq = pf_seq.saturating_add(1);
                    track_mint(&tr.mint, tracked_mints);
                    if let Some(&idx) = create_event_indices.get(&tr.mint) {
                        if tr.is_buy && out.creates[idx].initial_buy_sol_lamports == 0 {
                            out.creates[idx].initial_buy_sol_lamports = tr.leg_sol_lamports;
                            out.creates[idx].initial_buy_token_raw = tr.leg_token_raw;
                        }
                    }
                    out.trades.push(tr);
                }
            } else if disc == PUMPFUN_COMPLETE_EVENT_DISC || disc == PUMPFUN_MIGRATE_EVENT_DISC {
                if let Some(mig) =
                    decode_pumpfun_migration(raw, &disc, &signature, slot, tx_index, block_time)
                {
                    track_mint(&mig.mint, tracked_mints);
                    out.migrations.push(mig);
                }
            }
        } else if prog == PUMPSWAP_ID {
            if disc == PUMPSWAP_BUY_EVENT_DISC || disc == PUMPSWAP_SELL_EVENT_DISC {
                let is_buy = disc == PUMPSWAP_BUY_EVENT_DISC;
                if let Some(tr) = decode_pumpswap_trade(
                    raw,
                    is_buy,
                    &signature,
                    slot,
                    tx_index,
                    ps_seq,
                    block_time,
                    tx_version,
                    &program_ids,
                    &fee_accounts,
                    &signer,
                    &keys,
                    meta,
                    &token_accts,
                    created_mints,
                    tx_fee_lamports,
                    priority_fee_lamports,
                    jito_tip_lamports,
                    compute_units,
                ) {
                    ps_seq = ps_seq.saturating_add(1);
                    track_mint(&tr.mint, tracked_mints);
                    out.trades.push(tr);
                }
            } else if disc == PUMPSWAP_CREATE_POOL_EVENT_DISC {
                if let Some(mig) =
                    decode_pumpswap_create_pool(raw, &signature, slot, tx_index, block_time)
                {
                    track_mint(&mig.mint, tracked_mints);
                    out.migrations.push(mig);
                }
            } else if disc == PUMPSWAP_DEPOSIT_EVENT_DISC || disc == PUMPSWAP_WITHDRAW_EVENT_DISC {
                let kind = if disc == PUMPSWAP_DEPOSIT_EVENT_DISC {
                    "add_lp"
                } else {
                    "remove_lp"
                };
                if let Some(le) = decode_pumpswap_lp(
                    raw,
                    kind,
                    &signature,
                    slot,
                    tx_index,
                    ps_seq,
                    block_time,
                    &token_accts,
                ) {
                    ps_seq = ps_seq.saturating_add(1);
                    track_mint(&le.mint, tracked_mints);
                    out.liquidity_events.push(le);
                }
            }
        }
    }

    // 3. pump.fun creator-fee claims
    if touches_pumpfun
        && logs.iter().any(|l| {
            l.contains("Instruction: CollectCreatorFee")
                || l.contains("Instruction: DistributeFeeToHolders")
        })
    {
        let actor_delta = compute_owner_net_sol_delta(&signer, &keys, meta, &token_accts);
        let claimed_mint = token_accts
            .values()
            .find(|ta| !is_excluded_quote_mint(&ta.mint))
            .map(|ta| ta.mint.clone())
            .unwrap_or_default();
        out.liquidity_events.push(LiquidityEventRow {
            signature: signature.clone(),
            slot,
            tx_index,
            ix_index: 0,
            inner_ix_index: -1,
            block_time,
            received_at_ms: 0,
            venue: "pumpfun".to_string(),
            mint: claimed_mint,
            pool_address: String::new(),
            actor: signer.clone(),
            kind: "creator_fee_claim".to_string(),
            sol_delta_lamports: actor_delta,
            token_delta_raw: 0,
            post_sol_reserve: 0,
            post_token_reserve: 0,
        });
    }

    // 4. Meteora DAMM v2 & DLMM
    if touches_damm_v2 || touches_dlmm {
        let venue = if touches_damm_v2 {
            "meteora_damm_v2"
        } else {
            "meteora_dlmm"
        };
        let is_lp_add = logs
            .iter()
            .any(|l| l.contains("AddLiquidity") || l.contains("InitializePool"));
        let is_lp_rem = logs
            .iter()
            .any(|l| l.contains("RemoveLiquidity") || l.contains("RemoveAllLiquidity"));
        decode_meteora_from_balances(
            venue,
            is_lp_add,
            is_lp_rem,
            &signature,
            slot,
            tx_index,
            block_time,
            tx_version,
            &program_ids,
            &fee_accounts,
            &signer,
            &keys,
            meta,
            &token_accts,
            created_mints,
            tracked_mints,
            tx_fee_lamports,
            priority_fee_lamports,
            jito_tip_lamports,
            compute_units,
            &mut out,
        );
    }

    // 5. SPL Token & Token-2022 transfers / burns / mints / authority events on tracked mints
    if touches_spl {
        decode_spl_instructions(
            ixs,
            meta,
            &keys,
            &token_accts,
            tracked_mints,
            created_mints,
            &signature,
            slot,
            tx_index,
            block_time,
            touches_tracked_dex,
            &mut out,
        );
    }

    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_pumpfun_create(
    raw: &[u8],
    signature: &str,
    slot: u64,
    tx_index: u32,
    block_time: i64,
    keys: &[String],
    tx_fee_lamports: u64,
    priority_fee_lamports: u64,
    jito_tip_lamports: u64,
) -> Option<CreateRow> {
    let (name, off) = read_borsh_string(raw, 8)?;
    let (symbol, off) = read_borsh_string(raw, off)?;
    let (uri, off) = read_borsh_string(raw, off)?;
    let mint = read_pubkey_b58(raw, off)?;
    let bonding_curve = read_pubkey_b58(raw, off + 32)?;
    let user = read_pubkey_b58(raw, off + 64)?;
    let creator = if keys.iter().any(|k| k == &user) {
        user
    } else {
        keys.first().cloned().unwrap_or(user)
    };
    let is_token_2022 = keys.iter().any(|k| k == TOKEN_2022_ID);

    Some(CreateRow {
        signature: signature.to_string(),
        slot,
        tx_index,
        block_time,
        received_at_ms: 0,
        venue: "pumpfun".to_string(),
        mint,
        creator,
        bonding_curve,
        name,
        symbol,
        uri,
        initial_buy_sol_lamports: 0,
        initial_buy_token_raw: 0,
        is_token_2022,
        mint_authority_present: false,
        freeze_authority_present: false,
        tx_fee_lamports,
        priority_fee_lamports,
        jito_tip_lamports,
        raw_event_bytes: Vec::new(), // Omitted in historical extracts (archived in Old Faithful)
    })
}

#[allow(clippy::too_many_arguments)]
fn decode_pumpfun_trade(
    raw: &[u8],
    signature: &str,
    slot: u64,
    tx_index: u32,
    event_seq: u16,
    block_time: i64,
    tx_version: i8,
    program_ids: &str,
    fee_accounts: &str,
    signer: &str,
    keys: &[String],
    meta: &TransactionStatusMeta,
    token_accts: &HashMap<u32, TokenAcctMeta>,
    created_mints: &DashSet<String>,
    tx_fee_lamports: u64,
    priority_fee_lamports: u64,
    jito_tip_lamports: u64,
    compute_units: u64,
) -> Option<TradeRow> {
    if raw.len() < 129 {
        return None;
    }
    let mint = read_pubkey_b58(raw, 8)?;
    let sol_amount = read_u64_le(raw, 40)?;
    let token_amount = read_u64_le(raw, 48)?;
    let is_buy = raw[56] != 0;
    let user = read_pubkey_b58(raw, 57)?;
    let event_ts = read_i64_le(raw, 89).unwrap_or(block_time);
    let virtual_sol = read_u64_le(raw, 97)?;
    let virtual_token = read_u64_le(raw, 105)?;
    let real_sol = read_u64_le(raw, 113)?;
    let real_token = read_u64_le(raw, 121)?;
    let protocol_fee_bps = read_u64_le(raw, 161).unwrap_or(95).min(10_000) as u16;
    let creator_fee_bps = read_u64_le(raw, 209).unwrap_or(0).min(10_000) as u16;

    let trader_net_sol_lamports = compute_owner_net_sol_delta(&user, keys, meta, token_accts);
    let token_decimals = token_accts
        .values()
        .find(|ta| ta.mint == mint)
        .map(|ta| ta.decimals)
        .unwrap_or(6);

    Some(TradeRow {
        signature: signature.to_string(),
        slot,
        tx_index,
        ix_index: event_seq,
        inner_ix_index: -1,
        block_time: if block_time > 0 { block_time } else { event_ts },
        received_at_ms: 0,
        commitment: "finalized".to_string(),
        tx_version,
        venue: "pumpfun".to_string(),
        pool_address: String::new(),
        program_ids: program_ids.to_string(),
        fee_accounts: fee_accounts.to_string(),
        trader: user,
        signer: signer.to_string(),
        mint: mint.clone(),
        is_buy,
        leg_sol_lamports: sol_amount,
        leg_token_raw: token_amount,
        trader_net_sol_lamports,
        token_decimals,
        is_left_censored: !created_mints.contains(&mint),
        post_sol_reserve: real_sol,
        post_token_reserve: real_token,
        virtual_sol_reserve: virtual_sol,
        virtual_token_reserve: virtual_token,
        dlmm_active_bin_id: None,
        dlmm_bin_step: None,
        protocol_fee_bps,
        lp_fee_bps: 0,
        creator_fee_bps,
        tx_fee_lamports,
        priority_fee_lamports,
        jito_tip_lamports,
        compute_units,
        slippage_limit_raw: None,
        raw_event_bytes: Vec::new(),
    })
}

fn decode_pumpfun_migration(
    raw: &[u8],
    disc: &[u8; 8],
    signature: &str,
    slot: u64,
    tx_index: u32,
    block_time: i64,
) -> Option<MigrationRow> {
    if *disc == PUMPFUN_COMPLETE_EVENT_DISC && raw.len() >= 104 {
        let mint = read_pubkey_b58(raw, 40)?;
        let bc = read_pubkey_b58(raw, 72)?;
        return Some(MigrationRow {
            signature: signature.to_string(),
            slot,
            tx_index,
            block_time,
            received_at_ms: 0,
            mint,
            from_venue: "pumpfun".to_string(),
            to_venue: "pumpswap_pending".to_string(),
            pool_address: bc,
            initial_sol_liquidity: 0,
            initial_token_liquidity: 0,
        });
    }
    if *disc == PUMPFUN_MIGRATE_EVENT_DISC && raw.len() >= 160 {
        let mint = read_pubkey_b58(raw, 40)?;
        let token_amt = read_u64_le(raw, 72).unwrap_or(0);
        let sol_amt = read_u64_le(raw, 80).unwrap_or(0);
        let pool = read_pubkey_b58(raw, 128).unwrap_or_default();
        return Some(MigrationRow {
            signature: signature.to_string(),
            slot,
            tx_index,
            block_time,
            received_at_ms: 0,
            mint,
            from_venue: "pumpfun".to_string(),
            to_venue: "pumpswap".to_string(),
            pool_address: pool,
            initial_sol_liquidity: sol_amt,
            initial_token_liquidity: token_amt,
        });
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn decode_pumpswap_trade(
    raw: &[u8],
    is_buy: bool,
    signature: &str,
    slot: u64,
    tx_index: u32,
    event_seq: u16,
    block_time: i64,
    tx_version: i8,
    program_ids: &str,
    fee_accounts: &str,
    signer: &str,
    keys: &[String],
    meta: &TransactionStatusMeta,
    token_accts: &HashMap<u32, TokenAcctMeta>,
    created_mints: &DashSet<String>,
    tx_fee_lamports: u64,
    priority_fee_lamports: u64,
    jito_tip_lamports: u64,
    compute_units: u64,
) -> Option<TradeRow> {
    if raw.len() < 184 {
        return None;
    }
    let event_ts = read_i64_le(raw, 8).unwrap_or(block_time);
    let base_amount = read_u64_le(raw, 16)?;
    let slippage_limit = read_u64_le(raw, 24);
    let pool_base_reserves = read_u64_le(raw, 48)?;
    let pool_quote_reserves = read_u64_le(raw, 56)?;
    let quote_amount = read_u64_le(raw, 64)?;
    let lp_fee_bps = read_u64_le(raw, 72).unwrap_or(0).min(10_000) as u16;
    let protocol_fee_bps = read_u64_le(raw, 88).unwrap_or(0).min(10_000) as u16;
    let pool = read_pubkey_b58(raw, 120)?;
    let user = read_pubkey_b58(raw, 152)?;
    let creator_fee_bps = read_u64_le(raw, 344).unwrap_or(0).min(10_000) as u16;

    let mut mint = String::new();
    let mut token_decimals = 6u8;
    for ta in token_accts.values() {
        if ta.owner == pool && ta.mint != WSOL_MINT {
            mint = ta.mint.clone();
            token_decimals = ta.decimals;
            break;
        }
    }
    if mint.is_empty() {
        if let Some(ta) = token_accts.values().find(|ta| !is_excluded_quote_mint(&ta.mint)) {
            mint = ta.mint.clone();
            token_decimals = ta.decimals;
        } else {
            return None;
        }
    }
    if is_excluded_quote_mint(&mint) {
        return None;
    }

    let wsol_post = token_accts
        .values()
        .find(|ta| ta.owner == pool && ta.mint == WSOL_MINT)
        .map(|ta| ta.post_raw)?;

    let wsol_is_base =
        wsol_post.abs_diff(pool_base_reserves) < wsol_post.abs_diff(pool_quote_reserves);
    let (actual_is_buy, leg_sol_lamports, leg_token_raw, post_sol_reserve, post_token_reserve) =
        if wsol_is_base {
            (!is_buy, base_amount, quote_amount, pool_base_reserves, pool_quote_reserves)
        } else {
            (is_buy, quote_amount, base_amount, pool_quote_reserves, pool_base_reserves)
        };

    let trader_net_sol_lamports = compute_owner_net_sol_delta(&user, keys, meta, token_accts);

    Some(TradeRow {
        signature: signature.to_string(),
        slot,
        tx_index,
        ix_index: event_seq,
        inner_ix_index: -1,
        block_time: if block_time > 0 { block_time } else { event_ts },
        received_at_ms: 0,
        commitment: "finalized".to_string(),
        tx_version,
        venue: "pumpswap".to_string(),
        pool_address: pool,
        program_ids: program_ids.to_string(),
        fee_accounts: fee_accounts.to_string(),
        trader: user,
        signer: signer.to_string(),
        mint: mint.clone(),
        is_buy: actual_is_buy,
        leg_sol_lamports,
        leg_token_raw,
        trader_net_sol_lamports,
        token_decimals,
        is_left_censored: !created_mints.contains(&mint),
        post_sol_reserve,
        post_token_reserve,
        virtual_sol_reserve: 0,
        virtual_token_reserve: 0,
        dlmm_active_bin_id: None,
        dlmm_bin_step: None,
        protocol_fee_bps,
        lp_fee_bps,
        creator_fee_bps,
        tx_fee_lamports,
        priority_fee_lamports,
        jito_tip_lamports,
        compute_units,
        slippage_limit_raw: slippage_limit,
        raw_event_bytes: Vec::new(),
    })
}

fn decode_pumpswap_create_pool(
    raw: &[u8],
    signature: &str,
    slot: u64,
    tx_index: u32,
    block_time: i64,
) -> Option<MigrationRow> {
    if raw.len() < 196 {
        return None;
    }
    let base_mint = read_pubkey_b58(raw, 50)?;
    let quote_mint = read_pubkey_b58(raw, 82)?;
    let (mint, base_in, quote_in) = if quote_mint == WSOL_MINT {
        (base_mint, read_u64_le(raw, 116).unwrap_or(0), read_u64_le(raw, 124).unwrap_or(0))
    } else if base_mint == WSOL_MINT {
        (quote_mint, read_u64_le(raw, 124).unwrap_or(0), read_u64_le(raw, 116).unwrap_or(0))
    } else {
        return None;
    };
    let pool = read_pubkey_b58(raw, 164).unwrap_or_default();
    Some(MigrationRow {
        signature: signature.to_string(),
        slot,
        tx_index,
        block_time,
        received_at_ms: 0,
        mint,
        from_venue: "pumpfun".to_string(),
        to_venue: "pumpswap".to_string(),
        pool_address: pool,
        initial_sol_liquidity: quote_in,
        initial_token_liquidity: base_in,
    })
}

#[allow(clippy::too_many_arguments)]
fn decode_pumpswap_lp(
    raw: &[u8],
    kind: &str,
    signature: &str,
    slot: u64,
    tx_index: u32,
    seq: u16,
    block_time: i64,
    token_accts: &HashMap<u32, TokenAcctMeta>,
) -> Option<LiquidityEventRow> {
    if raw.len() < 160 {
        return None;
    }
    let pool_base_res = read_u64_le(raw, 56).unwrap_or(0);
    let pool_quote_res = read_u64_le(raw, 64).unwrap_or(0);
    let base_amt = read_u64_le(raw, 72).unwrap_or(0) as i64;
    let quote_amt = read_u64_le(raw, 80).unwrap_or(0) as i64;
    let pool = read_pubkey_b58(raw, 96)?;
    let user = read_pubkey_b58(raw, 128)?;

    let mint = token_accts
        .values()
        .find(|ta| ta.owner == pool && !is_excluded_quote_mint(&ta.mint))
        .map(|ta| ta.mint.clone())?;
    let sign = if kind == "remove_lp" { -1 } else { 1 };
    Some(LiquidityEventRow {
        signature: signature.to_string(),
        slot,
        tx_index,
        ix_index: seq,
        inner_ix_index: -1,
        block_time,
        received_at_ms: 0,
        venue: "pumpswap".to_string(),
        mint,
        pool_address: pool,
        actor: user,
        kind: kind.to_string(),
        sol_delta_lamports: sign * quote_amt,
        token_delta_raw: sign * base_amt,
        post_sol_reserve: pool_quote_res,
        post_token_reserve: pool_base_res,
    })
}

#[allow(clippy::too_many_arguments)]
fn decode_meteora_from_balances(
    venue: &str,
    is_lp_add: bool,
    is_lp_rem: bool,
    signature: &str,
    slot: u64,
    tx_index: u32,
    block_time: i64,
    tx_version: i8,
    program_ids: &str,
    fee_accounts: &str,
    signer: &str,
    keys: &[String],
    meta: &TransactionStatusMeta,
    token_accts: &HashMap<u32, TokenAcctMeta>,
    created_mints: &DashSet<String>,
    tracked_mints: &DashSet<String>,
    tx_fee_lamports: u64,
    priority_fee_lamports: u64,
    jito_tip_lamports: u64,
    compute_units: u64,
    out: &mut DecodedTxBatch,
) {
    let mut by_owner: HashMap<&str, (i64, String, i64, u64, u64, u8)> = HashMap::new();
    for ta in token_accts.values() {
        if ta.owner.is_empty() {
            continue;
        }
        let d = ta.post_raw as i64 - ta.pre_raw as i64;
        if d == 0 && ta.post_raw == 0 {
            continue;
        }
        let e = by_owner
            .entry(ta.owner.as_str())
            .or_insert((0, String::new(), 0, 0, 0, 6));
        if ta.mint == WSOL_MINT {
            e.0 = e.0.saturating_add(d);
            e.3 = e.3.max(ta.post_raw);
        } else if d.abs() >= e.2.abs() {
            e.1 = ta.mint.clone();
            e.2 = d;
            e.4 = ta.post_raw;
            e.5 = ta.decimals;
        }
    }

    for (&pool_owner, &(pool_wsol_d, ref mint, pool_tok_d, post_sol_res, post_tok_res, dec)) in
        &by_owner
    {
        if mint.is_empty() || pool_owner == signer || is_excluded_quote_mint(mint) {
            continue;
        }
        if pool_wsol_d == 0 && post_sol_res == 0 {
            continue;
        }
        if is_lp_add || is_lp_rem {
            if pool_wsol_d != 0 || pool_tok_d != 0 {
                track_mint(mint, tracked_mints);
                out.liquidity_events.push(LiquidityEventRow {
                    signature: signature.to_string(),
                    slot,
                    tx_index,
                    ix_index: out.liquidity_events.len() as u16,
                    inner_ix_index: -1,
                    block_time,
                    received_at_ms: 0,
                    venue: venue.to_string(),
                    mint: mint.clone(),
                    pool_address: pool_owner.to_string(),
                    actor: signer.to_string(),
                    kind: if is_lp_rem { "remove_lp" } else { "add_lp" }.to_string(),
                    sol_delta_lamports: pool_wsol_d,
                    token_delta_raw: pool_tok_d,
                    post_sol_reserve: post_sol_res,
                    post_token_reserve: post_tok_res,
                });
            }
            continue;
        }
        if (pool_wsol_d > 0 && pool_tok_d < 0) || (pool_wsol_d < 0 && pool_tok_d > 0) {
            let is_buy = pool_wsol_d > 0;
            track_mint(mint, tracked_mints);
            let trader_net_sol = compute_owner_net_sol_delta(signer, keys, meta, token_accts);
            out.trades.push(TradeRow {
                signature: signature.to_string(),
                slot,
                tx_index,
                ix_index: out.trades.len() as u16,
                inner_ix_index: -1,
                block_time,
                received_at_ms: 0,
                commitment: "finalized".to_string(),
                tx_version,
                venue: venue.to_string(),
                pool_address: pool_owner.to_string(),
                program_ids: program_ids.to_string(),
                fee_accounts: fee_accounts.to_string(),
                trader: signer.to_string(),
                signer: signer.to_string(),
                mint: mint.clone(),
                is_buy,
                leg_sol_lamports: pool_wsol_d.unsigned_abs(),
                leg_token_raw: pool_tok_d.unsigned_abs(),
                trader_net_sol_lamports: trader_net_sol,
                token_decimals: dec,
                is_left_censored: !created_mints.contains(mint),
                post_sol_reserve: post_sol_res,
                post_token_reserve: post_tok_res,
                virtual_sol_reserve: 0,
                virtual_token_reserve: 0,
                dlmm_active_bin_id: None,
                dlmm_bin_step: None,
                protocol_fee_bps: 0,
                lp_fee_bps: 0,
                creator_fee_bps: 0,
                tx_fee_lamports,
                priority_fee_lamports,
                jito_tip_lamports,
                compute_units,
                slippage_limit_raw: None,
                raw_event_bytes: Vec::new(),
            });
            break;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_spl_instructions(
    ixs: &[CompiledInstruction],
    meta: &TransactionStatusMeta,
    keys: &[String],
    token_accts: &HashMap<u32, TokenAcctMeta>,
    tracked_mints: &DashSet<String>,
    created_mints: &DashSet<String>,
    signature: &str,
    slot: u64,
    tx_index: u32,
    block_time: i64,
    touches_tracked_dex: bool,
    out: &mut DecodedTxBatch,
) {
    if !token_accts
        .values()
        .any(|ta| is_tracked_mint(&ta.mint, tracked_mints))
    {
        return;
    }
    for (ix_idx, ix) in ixs.iter().enumerate() {
        if let Some(prog) = keys.get(ix.program_id_index as usize) {
            if prog == SPL_TOKEN_ID || prog == TOKEN_2022_ID {
                parse_single_spl_ix(
                    &ix.data,
                    &ix.accounts,
                    keys,
                    token_accts,
                    tracked_mints,
                    created_mints,
                    signature,
                    slot,
                    tx_index,
                    ix_idx as u16,
                    -1,
                    block_time,
                    touches_tracked_dex,
                    out,
                );
            }
        }
    }
    if let Some(inners) = &meta.inner_instructions {
        for grp in inners {
            let parent_ix = grp.index as u16;
            for (inner_idx, iix) in grp.instructions.iter().enumerate() {
                let ix = &iix.instruction;
                if let Some(prog) = keys.get(ix.program_id_index as usize) {
                    if prog == SPL_TOKEN_ID || prog == TOKEN_2022_ID {
                        parse_single_spl_ix(
                            &ix.data,
                            &ix.accounts,
                            keys,
                            token_accts,
                            tracked_mints,
                            created_mints,
                            signature,
                            slot,
                            tx_index,
                            parent_ix,
                            inner_idx as i16,
                            block_time,
                            touches_tracked_dex,
                            out,
                        );
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn parse_single_spl_ix(
    data: &[u8],
    accounts: &[u8],
    keys: &[String],
    token_accts: &HashMap<u32, TokenAcctMeta>,
    tracked_mints: &DashSet<String>,
    created_mints: &DashSet<String>,
    signature: &str,
    slot: u64,
    tx_index: u32,
    ix_index: u16,
    inner_ix_index: i16,
    block_time: i64,
    touches_tracked_dex: bool,
    out: &mut DecodedTxBatch,
) {
    let Some(&tag) = data.first() else {
        return;
    };
    match tag {
        3 | 12 => {
            let Some(amount) = read_u64_le(data, 1).filter(|&v| v > 0) else {
                return;
            };
            let (src_idx, dst_idx) = if tag == 3 {
                let (Some(&s), Some(&d)) = (accounts.first(), accounts.get(1)) else {
                    return;
                };
                (s as u32, d as u32)
            } else {
                let (Some(&s), Some(&d)) = (accounts.first(), accounts.get(2)) else {
                    return;
                };
                (s as u32, d as u32)
            };
            let src_meta = token_accts.get(&src_idx);
            let dst_meta = token_accts.get(&dst_idx);
            let mint = src_meta
                .map(|m| m.mint.as_str())
                .or_else(|| dst_meta.map(|m| m.mint.as_str()))
                .unwrap_or("");
            if !is_tracked_mint(mint, tracked_mints) {
                return;
            }
            if touches_tracked_dex && inner_ix_index >= 0 {
                return;
            }
            out.token_transfers.push(TokenTransferRow {
                signature: signature.to_string(),
                slot,
                tx_index,
                ix_index,
                inner_ix_index,
                block_time,
                received_at_ms: 0,
                mint: mint.to_string(),
                from_owner: src_meta
                    .map(|m| m.owner.clone())
                    .unwrap_or_else(|| keys.get(src_idx as usize).cloned().unwrap_or_default()),
                to_owner: dst_meta
                    .map(|m| m.owner.clone())
                    .unwrap_or_else(|| keys.get(dst_idx as usize).cloned().unwrap_or_default()),
                amount_raw: amount,
                kind: "transfer".to_string(),
                is_swap_tx: touches_tracked_dex,
            });
        }
        8 | 15 => {
            let Some(amount) = read_u64_le(data, 1).filter(|&v| v > 0) else {
                return;
            };
            let Some(&acct_idx) = accounts.first() else {
                return;
            };
            let acct_meta = token_accts.get(&(acct_idx as u32));
            let mint = acct_meta
                .map(|m| m.mint.as_str())
                .or_else(|| accounts.get(1).and_then(|&i| keys.get(i as usize).map(|s| s.as_str())))
                .unwrap_or("");
            if !is_tracked_mint(mint, tracked_mints) {
                return;
            }
            out.token_transfers.push(TokenTransferRow {
                signature: signature.to_string(),
                slot,
                tx_index,
                ix_index,
                inner_ix_index,
                block_time,
                received_at_ms: 0,
                mint: mint.to_string(),
                from_owner: acct_meta.map(|m| m.owner.clone()).unwrap_or_default(),
                to_owner: String::new(),
                amount_raw: amount,
                kind: "burn".to_string(),
                is_swap_tx: touches_tracked_dex,
            });
        }
        7 | 14 => {
            let Some(amount) = read_u64_le(data, 1).filter(|&v| v > 0) else {
                return;
            };
            let (Some(&mint_idx), Some(&dst_idx)) = (accounts.first(), accounts.get(1)) else {
                return;
            };
            let dst_meta = token_accts.get(&(dst_idx as u32));
            let mint = keys
                .get(mint_idx as usize)
                .map(|s| s.as_str())
                .or_else(|| dst_meta.map(|m| m.mint.as_str()))
                .unwrap_or("");
            if !is_tracked_mint(mint, tracked_mints) {
                return;
            }
            let to_owner = dst_meta.map(|m| m.owner.clone()).unwrap_or_default();
            out.token_transfers.push(TokenTransferRow {
                signature: signature.to_string(),
                slot,
                tx_index,
                ix_index,
                inner_ix_index,
                block_time,
                received_at_ms: 0,
                mint: mint.to_string(),
                from_owner: String::new(),
                to_owner: to_owner.clone(),
                amount_raw: amount,
                kind: "mint_to".to_string(),
                is_swap_tx: touches_tracked_dex,
            });
            if created_mints.contains(mint) && !touches_tracked_dex {
                out.liquidity_events.push(LiquidityEventRow {
                    signature: signature.to_string(),
                    slot,
                    tx_index,
                    ix_index,
                    inner_ix_index,
                    block_time,
                    received_at_ms: 0,
                    venue: "spl_token".to_string(),
                    mint: mint.to_string(),
                    pool_address: String::new(),
                    actor: to_owner,
                    kind: "post_launch_mint".to_string(),
                    sol_delta_lamports: 0,
                    token_delta_raw: amount as i64,
                    post_sol_reserve: 0,
                    post_token_reserve: 0,
                });
            }
        }
        6 | 10 | 11 => {
            let Some(&target_idx) = accounts.first() else {
                return;
            };
            let target_key = keys.get(target_idx as usize).map(|s| s.as_str()).unwrap_or("");
            let mint = if is_tracked_mint(target_key, tracked_mints) {
                target_key
            } else if let Some(m) = accounts
                .get(1)
                .and_then(|&i| keys.get(i as usize).map(|s| s.as_str()))
                .filter(|k| is_tracked_mint(k, tracked_mints))
            {
                m
            } else {
                return;
            };
            if tag == 6 && touches_tracked_dex {
                return;
            }
            out.liquidity_events.push(LiquidityEventRow {
                signature: signature.to_string(),
                slot,
                tx_index,
                ix_index,
                inner_ix_index,
                block_time,
                received_at_ms: 0,
                venue: "spl_token".to_string(),
                mint: mint.to_string(),
                pool_address: String::new(),
                actor: keys.first().cloned().unwrap_or_default(),
                kind: match tag {
                    6 => "set_authority",
                    10 => "freeze",
                    _ => "thaw",
                }
                .to_string(),
                sol_delta_lamports: 0,
                token_delta_raw: 0,
                post_sol_reserve: 0,
                post_token_reserve: 0,
            });
        }
        _ => {}
    }
}

fn parse_failed_tx_intent(
    ixs: &[CompiledInstruction],
    keys: &[String],
    meta: &TransactionStatusMeta,
) -> (Option<bool>, Option<u64>, Option<u64>, Option<String>) {
    let mut mint_hint: Option<String> = meta
        .pre_token_balances
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|tb| !is_excluded_quote_mint(&tb.mint))
        .map(|tb| tb.mint.clone());

    for ix in ixs {
        let Some(prog) = keys.get(ix.program_id_index as usize) else {
            continue;
        };
        if ix.data.len() < 24 {
            continue;
        }
        let disc: [u8; 8] = ix.data[0..8].try_into().unwrap_or([0; 8]);
        if prog == PUMPFUN_ID {
            if mint_hint.is_none() {
                mint_hint = ix.accounts.get(2).and_then(|&i| keys.get(i as usize).cloned());
            }
            if disc == PUMPFUN_IX_BUY {
                return (Some(true), read_u64_le(&ix.data, 16), read_u64_le(&ix.data, 16), mint_hint);
            } else if disc == PUMPFUN_IX_SELL {
                return (Some(false), read_u64_le(&ix.data, 8), read_u64_le(&ix.data, 16), mint_hint);
            }
        } else if prog == PUMPSWAP_ID {
            if mint_hint.is_none() {
                mint_hint = ix.accounts.get(3).and_then(|&i| keys.get(i as usize).cloned());
            }
            if disc == PUMPSWAP_IX_BUY || disc == PUMPSWAP_IX_BUY_EXACT_QUOTE {
                return (Some(true), read_u64_le(&ix.data, 8), read_u64_le(&ix.data, 16), mint_hint);
            } else if disc == PUMPSWAP_IX_SELL {
                return (Some(false), read_u64_le(&ix.data, 8), read_u64_le(&ix.data, 16), mint_hint);
            }
        }
    }
    (None, None, None, mint_hint)
}
