"""Standalone zero-Modal-compute Old Faithful -> DuckDB 8-table Parquet -> Modal Volume runner.

Works identically on GitHub Actions (free 4-vCPU/16GB), Google Colab Pro (High-RAM CPU),
or local Mac. Produces 100% identical `/v1/` Parquet tables and `_done/eXXXX.json` metadata
as `intel/jobs/backfill_to_volume.py`, then uploads atomically via Modal Python SDK
(`batch_upload`) using `MODAL_TOKEN_ID` + `MODAL_TOKEN_SECRET` (or active local profile).

Usage:
  python intel/backfill/run_epoch_local.py --epoch 1022 --threads 4 --duckdb-mem 11GB
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import random
import shutil
import subprocess
import sys
import time
from pathlib import Path

import duckdb
import modal

VOLUME_NAME = "agreegator-intel-cache"
ROOT_REMOTE = "/v1"


def get_modal_volumes() -> list[tuple[str, modal.Volume]]:
    vols: list[tuple[str, modal.Volume]] = []
    tid1 = os.environ.get("MODAL_TOKEN_ID")
    tsec1 = os.environ.get("MODAL_TOKEN_SECRET")
    if tid1 and tsec1:
        c1 = modal.Client.from_credentials(tid1, tsec1)
        vols.append(("acct1", modal.Volume.from_name(VOLUME_NAME, create_if_missing=True, client=c1)))
    else:
        vols.append(("default", modal.Volume.from_name(VOLUME_NAME, create_if_missing=True)))

    tid2 = os.environ.get("MODAL_ACCT2_TOKEN_ID")
    tsec2 = os.environ.get("MODAL_ACCT2_TOKEN_SECRET")
    if tid2 and tsec2:
        c2 = modal.Client.from_credentials(tid2, tsec2)
        vols.append(("acct2", modal.Volume.from_name(VOLUME_NAME, create_if_missing=True, client=c2)))
    return vols


def remote_done_exists(vol: modal.Volume, part: str) -> bool:
    try:
        entries = vol.listdir(f"{ROOT_REMOTE}/_done/{part}.json")
        return len(entries) > 0
    except Exception:
        return False


def find_extractor(explicit: str | None) -> str:
    if explicit:
        return explicit
    candidates = [
        "/usr/local/bin/old-faithful-extractor",
        str(Path(__file__).resolve().parent / "rust_extractor" / "target" / "release" / "old-faithful-extractor"),
    ]
    for c in candidates:
        if os.path.isfile(c) and os.access(c, os.X_OK):
            return c
    raise FileNotFoundError(f"old-faithful-extractor binary not found in {candidates}")


def run_epoch(
    epoch: int,
    *,
    threads: int = 4,
    duckdb_mem: str = "11GB",
    pump_only: bool = True,
    force: bool = False,
    extractor_bin: str | None = None,
    max_slots: int | None = None,
    no_upload: bool = False,
    remote_root: str = ROOT_REMOTE,
) -> dict:
    t0 = time.time()
    part = f"e{epoch}"

    def log(msg: str) -> None:
        print(f"[{part} {time.time() - t0:7.1f}s] {msg}", flush=True)

    vols = [] if no_upload else get_modal_volumes()
    target_vols = []
    for label, v in vols:
        if not force and remote_root == ROOT_REMOTE and remote_done_exists(v, part):
            log(f"[{label}] already has _done/{part}.json")
        else:
            target_vols.append((label, v))
    if not no_upload and not target_vols:
        log("already exists on all configured Modal Volumes, skipping.")
        return {"part": part, "skipped": True}

    bin_path = find_extractor(extractor_bin)
    raw_dir = f"/tmp/of_extract_e{epoch}"
    duck_tmp = f"/tmp/duck_tmp_e{epoch}"
    out_root = f"/tmp/out_e{epoch}"
    db_path = f"/tmp/work_{part}_{int(t0)}.duckdb"

    for d in (raw_dir, duck_tmp, out_root):
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d, exist_ok=True)

    # 1. Stream Old Faithful -> local raw Parquet (--no-s3, --pump-only)
    cmd = [bin_path, "--epoch", str(epoch), "--threads", str(threads), "--no-s3"]
    if pump_only:
        cmd.append("--pump-only")
    if max_slots is not None:
        cmd.extend(["--max-slots", str(max_slots)])

    log(f"launching: {' '.join(cmd)}")
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
    assert proc.stdout is not None
    for line in proc.stdout:
        if (
            "progress" in line.lower()
            or "SUMMARY" in line
            or "ERROR" in line
            or "Starting" in line
            or "WARN" in line
        ):
            print(line, end="", flush=True)
    rc = proc.wait()
    if rc != 0:
        raise RuntimeError(f"Extractor exited with code {rc} for epoch {epoch}")
    log("extraction complete; compacting into 8-table /v1/ schema with DuckDB")

    # 2. Compact with DuckDB (exact 1:1 schema parity with intel/jobs/backfill_to_volume.py,
    #    tuned for 16GB RAM / 75GB disk GitHub Actions runners: :memory: DB so dropped tables
    #    reclaim disk immediately, delete raw parquets per-table after writing, and stream
    #    90M+ failed_txs directly without materializing duplicate 90M-row temp tables).
    import glob as _glob

    con = duckdb.connect(":memory:")
    con.execute(f"SET temp_directory='{duck_tmp}'")
    con.execute(f"SET memory_limit='{duckdb_mem}'")
    con.execute("SET preserve_insertion_order=false")

    def src(tbl: str) -> str:
        return f"{raw_dir}/{tbl}_e{epoch}_p*.parquet"

    def rm_raw(tbl: str) -> None:
        for p in _glob.glob(src(tbl)):
            try:
                os.remove(p)
            except OSError:
                pass

    venue_filter = "WHERE venue IN ('pumpfun', 'pumpswap')" if pump_only else ""
    stats: dict = {"part": part, "complete": True, "pump_only": pump_only, "rows": {}, "raw_rows": {}}

    # Build tiny slot_time table first (~432k rows, <10 MB) directly from parquet scans
    con.execute(
        f"""CREATE TABLE slot_time AS
            SELECT slot, max(block_time) AS block_time FROM (
                SELECT slot, block_time FROM read_parquet('{src("trades")}') WHERE block_time > 0
                UNION ALL
                SELECT slot, block_time FROM read_parquet('{src("token_transfers")}') WHERE block_time > 0
            ) GROUP BY slot"""
    )
    smin, smax, bmin, bmax = con.execute(
        "SELECT min(slot), max(slot), min(block_time), max(block_time) FROM slot_time"
    ).fetchone()
    slot_ms = 1000.0 * (bmax - bmin) / max(1, smax - smin)
    stats["slot_ms"] = round(slot_ms, 1)
    stats["slot_range"] = [smin, smax]
    stats["block_time_range_utc"] = [
        dt.datetime.fromtimestamp(bmin, dt.timezone.utc).isoformat(),
        dt.datetime.fromtimestamp(bmax, dt.timezone.utc).isoformat(),
    ]

    def bt_fill_src(subq: str) -> str:
        # Pure expression (zero JOIN!) so DuckDB can NEVER flip a LEFT JOIN and hash-build
        # 50M-90M rows into an 84 GiB hash table. Rust fill_bt already fills >99.9% of block_time.
        return f"""SELECT r.* REPLACE (
                       CASE WHEN r.block_time > 0 THEN r.block_time
                            ELSE {bmin} + CAST(round((r.slot - {smin}) * {slot_ms} / 1000.0) AS BIGINT) END AS block_time),
                       (r.block_time <= 0) AS block_time_filled
                   FROM ({subq}) r"""

    def write(name: str, sql: str, order: str) -> None:
        out_dir = f"{out_root}/{name}/part={part}"
        os.makedirs(out_dir, exist_ok=True)
        tw = time.time()
        log(f"compacting {name}...")
        con.execute(
            f"""COPY ({sql} ORDER BY {order}) TO '{out_dir}/data.parquet'
                (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 250000)"""
        )
        stats["rows"][name] = con.execute(
            f"SELECT count(*) FROM read_parquet('{out_dir}/data.parquet')"
        ).fetchone()[0]
        log(f"wrote {name}: {stats['rows'][name]} ({time.time() - tw:.1f}s)")

    tr_subq = f"""SELECT
          slot, tx_index, ix_index, inner_ix_index, venue, block_time, received_at_ms, tx_version,
          pool_address, trader, (signer = trader) AS signer_is_trader, mint, is_buy,
          leg_sol_lamports, leg_token_raw, trader_net_sol_lamports, token_decimals, is_left_censored,
          post_sol_reserve, post_token_reserve, virtual_sol_reserve, virtual_token_reserve,
          dlmm_active_bin_id, dlmm_bin_step, protocol_fee_bps, lp_fee_bps, creator_fee_bps,
          tx_fee_lamports, priority_fee_lamports, jito_tip_lamports, compute_units, slippage_limit_raw,
          program_ids, fee_accounts
        FROM read_parquet('{src("trades")}') {venue_filter}"""
    write(
        "trades",
        f"""WITH f AS ({bt_fill_src(tr_subq)}),
                 d AS (SELECT * FROM f QUALIFY row_number() OVER (
                          PARTITION BY slot, tx_index, ix_index, inner_ix_index, venue
                          ORDER BY received_at_ms) = 1)
            SELECT *, (count(*) OVER (PARTITION BY slot, tx_index, ix_index, inner_ix_index) > 1) AS is_multihop
            FROM d""",
        "slot, tx_index, ix_index, inner_ix_index, venue",
    )
    stats["raw_rows"]["trades"] = stats["rows"]["trades"]
    rm_raw("trades")

    tt_subq = f"""SELECT slot, tx_index, ix_index, inner_ix_index, block_time, received_at_ms,
               mint, from_owner, to_owner, amount_raw, kind, is_swap_tx
        FROM read_parquet('{src("token_transfers")}')"""
    write(
        "token_transfers",
        f"""SELECT * FROM ({bt_fill_src(tt_subq)}) QUALIFY row_number() OVER (
                PARTITION BY slot, tx_index, ix_index, inner_ix_index ORDER BY received_at_ms) = 1""",
        "slot, tx_index, ix_index, inner_ix_index",
    )
    stats["raw_rows"]["token_transfers"] = stats["rows"]["token_transfers"]
    rm_raw("token_transfers")

    le_subq = f"""SELECT slot, tx_index, ix_index, inner_ix_index, block_time, received_at_ms,
               venue, mint, pool_address, actor, kind, sol_delta_lamports, token_delta_raw,
               post_sol_reserve, post_token_reserve
        FROM read_parquet('{src("liquidity_events")}') {venue_filter}"""
    write(
        "liquidity_events",
        f"""SELECT * FROM ({bt_fill_src(le_subq)}) QUALIFY row_number() OVER (
                PARTITION BY slot, tx_index, ix_index, inner_ix_index, venue, kind ORDER BY received_at_ms) = 1""",
        "slot, tx_index, ix_index, inner_ix_index",
    )
    rm_raw("liquidity_events")

    cr_subq = f"""SELECT * EXCLUDE (signature, raw_event_bytes, schema_version, collector_version)
        FROM read_parquet('{src("creates")}')"""
    write(
        "creates",
        f"""SELECT * FROM ({bt_fill_src(cr_subq)}) QUALIFY row_number() OVER (
                PARTITION BY mint ORDER BY slot, tx_index) = 1""",
        "slot, tx_index",
    )
    rm_raw("creates")

    mg_subq = f"""SELECT * EXCLUDE (signature, schema_version, collector_version)
        FROM read_parquet('{src("migrations")}')"""
    write(
        "migrations",
        f"""SELECT * FROM ({bt_fill_src(mg_subq)}) QUALIFY row_number() OVER (
                PARTITION BY mint, slot, tx_index ORDER BY received_at_ms) = 1""",
        "slot, tx_index",
    )
    rm_raw("migrations")
    write("slot_time", "SELECT slot, block_time FROM slot_time", "slot")

    # Phase 1 checkpoint upload: save the 6 already-compacted tables (including the 2.5h trades
    # table!) to Modal Volumes BEFORE running failed_1m/failed_mint_1m, so 2+ hours of work
    # can never be lost if anything hiccups later. (_done/eXXXX.json is only written after Phase 2.)
    def upload_tables(table_names: list[str], include_done: bool = False) -> None:
        if not target_vols:
            return
        total_bytes = sum(
            os.path.getsize(f"{out_root}/{name}/part={part}/data.parquet") for name in table_names
        )
        for label, vol in target_vols:
            log(
                f"[{label}] uploading {len(table_names)} table(s) ({total_bytes / 1e9:.2f} GB)"
                f"{' + _done/' + part + '.json' if include_done else ''}..."
            )
            tu = time.time()
            for attempt in range(1, 7):
                try:
                    with vol.batch_upload(force=True) as batch:
                        for name in table_names:
                            batch.put_file(
                                f"{out_root}/{name}/part={part}/data.parquet",
                                f"{remote_root}/{name}/part={part}/data.parquet",
                            )
                        if include_done:
                            batch.put_file(done_local, f"{remote_root}/_done/{part}.json")
                    break
                except Exception as exc:
                    log(f"WARN [{label}] upload attempt {attempt} failed: {exc}")
                    if attempt == 6:
                        raise
                    time.sleep(5 * attempt + random.uniform(1.0, 5.0))
            log(f"[{label}] committed in {time.time() - tu:.1f}s")

    phase1_tables = ["trades", "token_transfers", "liquidity_events", "creates", "migrations", "slot_time"]
    if target_vols:
        upload_tables(phase1_tables, include_done=False)
        for name in phase1_tables:
            shutil.rmtree(f"{out_root}/{name}", ignore_errors=True)

    # Pure streaming aggregation from Parquet with ZERO JOINs (so DuckDB can NEVER flip a
    # LEFT JOIN and hash-build 80M-90M failed_txs rows into an 84 GiB hash table!).
    bt_expr = (
        f"CASE WHEN block_time > 0 THEN block_time "
        f"ELSE {bmin} + CAST(round((slot - {smin}) * {slot_ms} / 1000.0) AS BIGINT) END"
    )
    stats["raw_rows"]["failed_txs"] = con.execute(
        f"SELECT count(*) FROM read_parquet('{src('failed_txs')}') {venue_filter}"
    ).fetchone()[0]
    write(
        "failed_1m",
        f"""SELECT (({bt_expr}) // 60) * 60000 AS minute_ms, venue, is_buy, err_code, count(*) AS n,
                   CAST(avg(priority_fee_lamports) AS BIGINT) AS prio_fee_p50,
                   CAST(avg(jito_tip_lamports) AS BIGINT) AS jito_tip_p50,
                   CAST(avg(compute_units) AS BIGINT) AS cu_p50
            FROM read_parquet('{src("failed_txs")}')
            {venue_filter}
            GROUP BY 1, 2, 3, 4""",
        "minute_ms, venue",
    )
    write(
        "failed_mint_1m",
        f"""SELECT mint, (({bt_expr}) // 60) * 60000 AS minute_ms, venue, count(*) AS n,
                   count(*) FILTER (WHERE is_buy) AS n_buy
            FROM read_parquet('{src("failed_txs")}')
            WHERE mint IS NOT NULL {('AND venue IN (\'pumpfun\', \'pumpswap\')' if pump_only else '')}
            GROUP BY 1, 2, 3""",
        "minute_ms, mint",
    )
    rm_raw("failed_txs")
    con.close()

    # Remove raw_dir immediately to free disk before Phase 2 upload
    shutil.rmtree(raw_dir, ignore_errors=True)
    shutil.rmtree(duck_tmp, ignore_errors=True)
    if os.path.exists(db_path):
        os.remove(db_path)

    stats["elapsed_sec"] = round(time.time() - t0, 1)
    stats["built_at_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
    done_local = f"{out_root}/{part}.json"
    with open(done_local, "w") as f:
        json.dump(stats, f, indent=1)

    # Phase 2 upload: commit failed_1m + failed_mint_1m + _done/eXXXX.json
    if target_vols:
        upload_tables(["failed_1m", "failed_mint_1m"], include_done=True)
        shutil.rmtree(out_root, ignore_errors=True)
    else:
        log(f"--no-upload set; compacted Parquet left in {out_root}")

    return stats


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--epoch", type=int, required=True)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--duckdb-mem", default="11GB")
    ap.add_argument("--full-venues", action="store_true", help="Disable --pump-only filter")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--extractor-bin", default=None)
    ap.add_argument("--max-slots", type=int, default=None)
    ap.add_argument("--no-upload", action="store_true")
    ap.add_argument("--remote-root", default=ROOT_REMOTE)
    args = ap.parse_args()

    res = run_epoch(
        args.epoch,
        threads=args.threads,
        duckdb_mem=args.duckdb_mem,
        pump_only=not args.full_venues,
        force=args.force,
        extractor_bin=args.extractor_bin,
        max_slots=args.max_slots,
        no_upload=args.no_upload,
        remote_root=args.remote_root,
    )
    print(json.dumps(res, indent=2), flush=True)


if __name__ == "__main__":
    main()
