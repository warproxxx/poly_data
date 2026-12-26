"""
Join raw order-fill events with market metadata to produce labeled trades.

Input:  data/orderFilled.csv  (written by update_chain.py)
Output: processed/trades.csv
"""

import warnings

warnings.filterwarnings("ignore")

import csv
import json
import math
import os
import sys

import pandas as pd
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from poly_utils.utils import get_lean_markets, update_missing_tokens

ORDERS_CSV = "data/orderFilled.csv"
TRADES_CSV = "processed/trades.csv"
PROCESS_CURSOR_FILE = "processed/process_cursor.json"

# Chunk size for streaming the orders CSV through the join.
# Default 0 = chunking disabled (load everything in one pass).
# Set e.g. PROCESS_CHUNK_SIZE=500000 to bound memory on large orderFilled.csv files.
CHUNK_SIZE = int(os.environ.get("PROCESS_CHUNK_SIZE", "0"))


def _processed_df(df: pl.DataFrame, markets_df: pl.DataFrame) -> pl.DataFrame:
    markets_df = markets_df.rename({"id": "market_id"})

    markets_long = markets_df.select(["market_id", "token1", "token2"]).unpivot(
        index="market_id",
        on=["token1", "token2"],
        variable_name="side",
        value_name="asset_id",
    )
    if "pos_token1" in markets_df.columns and "pos_token2" in markets_df.columns:
        pos_long = (
            markets_df.select(["market_id", "pos_token1", "pos_token2"])
            .unpivot(
                index="market_id",
                on=["pos_token1", "pos_token2"],
                variable_name="side",
                value_name="asset_id",
            )
            .with_columns(
                pl.when(pl.col("side") == "pos_token1")
                .then(pl.lit("token1"))
                .otherwise(pl.lit("token2"))
                .alias("side")
            )
        )
        markets_long = pl.concat([markets_long, pos_long])
    markets_long = (
        markets_long.filter(pl.col("asset_id").is_not_null() & (pl.col("asset_id") != ""))
        .unique(subset=["asset_id"], keep="first")
    )

    df = df.with_columns(
        pl.when(pl.col("makerAssetId") != "0")
        .then(pl.col("makerAssetId"))
        .otherwise(pl.col("takerAssetId"))
        .alias("nonusdc_asset_id")
    )

    df = df.join(
        markets_long,
        left_on="nonusdc_asset_id",
        right_on="asset_id",
        how="left",
    )

    df = df.with_columns(
        [
            pl.when(pl.col("makerAssetId") == "0")
            .then(pl.lit("USDC"))
            .otherwise(pl.col("side"))
            .alias("makerAsset"),
            pl.when(pl.col("takerAssetId") == "0")
            .then(pl.lit("USDC"))
            .otherwise(pl.col("side"))
            .alias("takerAsset"),
            pl.col("market_id"),
        ]
    )

    df = df[
        [
            "timestamp",
            "market_id",
            "maker",
            "makerAsset",
            "makerAssetId",
            "makerAmountFilled",
            "taker",
            "takerAsset",
            "takerAmountFilled",
            "transactionHash",
        ]
    ]

    # USDC has 6 decimals. Outcome tokens also have 6 (CTF wraps to 6 for parity).
    df = df.with_columns(
        [
            (pl.col("makerAmountFilled") / 10**6).alias("makerAmountFilled"),
            (pl.col("takerAmountFilled") / 10**6).alias("takerAmountFilled"),
        ]
    )

    df = df.with_columns(
        [
            pl.when(pl.col("takerAsset") == "USDC")
            .then(pl.lit("BUY"))
            .otherwise(pl.lit("SELL"))
            .alias("taker_direction"),
            pl.when(pl.col("takerAsset") == "USDC")
            .then(pl.lit("SELL"))
            .otherwise(pl.lit("BUY"))
            .alias("maker_direction"),
        ]
    )

    df = df.with_columns(
        [
            # Derive from the raw assetId (never null) so unknown markets stay null
            # instead of leaking the literal "USDC" through polars three-valued logic.
            pl.when(pl.col("makerAssetId") == "0")
            .then(pl.col("takerAsset"))
            .otherwise(pl.col("makerAsset"))
            .alias("nonusdc_side"),
            pl.when(pl.col("takerAsset") == "USDC")
            .then(pl.col("takerAmountFilled"))
            .otherwise(pl.col("makerAmountFilled"))
            .alias("usd_amount"),
            pl.when(pl.col("takerAsset") != "USDC")
            .then(pl.col("takerAmountFilled"))
            .otherwise(pl.col("makerAmountFilled"))
            .alias("token_amount"),
            pl.when(pl.col("takerAsset") == "USDC")
            .then(pl.col("takerAmountFilled") / pl.col("makerAmountFilled"))
            .otherwise(pl.col("makerAmountFilled") / pl.col("takerAmountFilled"))
            .cast(pl.Float64)
            .alias("price"),
        ]
    )

    return df[
        [
            "timestamp",
            "market_id",
            "maker",
            "taker",
            "nonusdc_side",
            "maker_direction",
            "taker_direction",
            "price",
            "usd_amount",
            "token_amount",
            "transactionHash",
        ]
    ]


def _read_last_line(path: str) -> str:
    """Return the last non-empty line of a (possibly huge) text file without
    loading it — seek backwards from EOF in chunks. Cross-platform replacement
    for shelling out to `tail` (which doesn't exist on Windows)."""
    with open(path, "rb") as f:
        f.seek(0, os.SEEK_END)
        pos = f.tell()
        if pos == 0:
            return ""
        buf = b""
        while pos > 0:
            step = min(4096, pos)
            pos -= step
            f.seek(pos)
            buf = f.read(step) + buf
            stripped = buf.rstrip(b"\r\n")
            nl = stripped.rfind(b"\n")
            if nl != -1:
                return stripped[nl + 1:].decode("utf-8", errors="replace")
        return buf.rstrip(b"\r\n").decode("utf-8", errors="replace")


def _save_process_cursor(marker: dict) -> None:
    os.makedirs(os.path.dirname(PROCESS_CURSOR_FILE) or ".", exist_ok=True)
    tmp = PROCESS_CURSOR_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(marker, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, PROCESS_CURSOR_FILE)


def _is_strict_int(val) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _read_last_line_before(path: str, offset: int) -> str:
    """Read the last non-empty CSV line ending strictly at byte `offset` (which must end with b'\\n')."""
    with open(path, "rb") as fh:
        pos = offset - 1
        while pos > 0:
            fh.seek(pos - 1)
            if fh.read(1) in (b"\r", b"\n"):
                pos -= 1
            else:
                break
        if pos <= 0:
            return ""
        end = pos
        buf = b""
        while pos > 0:
            step = min(4096, pos)
            pos -= step
            fh.seek(pos)
            chunk = fh.read(step)
            buf = chunk + buf
            nl = buf.rfind(b"\n")
            if nl != -1:
                return buf[nl + 1:len(buf) - (len(buf) - (end - pos))].decode("utf-8", errors="replace")
        return buf[:end].decode("utf-8", errors="replace")


def _count_csv_data_rows(path: str, header_len: int, offset: int) -> int:
    """Count newline-terminated CSV data rows in `[header_len, offset)` using O(1) memory."""
    if offset <= header_len:
        return 0
    count = 0
    remaining = offset - header_len
    with open(path, "rb") as fh:
        fh.seek(header_len)
        while remaining > 0:
            chunk = fh.read(min(1024 * 1024, remaining))
            if not chunk:
                break
            count += chunk.count(b"\n")
            remaining -= len(chunk)
    return count


def _read_orders_row_at(orders_path: str, one_based_row: int) -> tuple[list[str], dict[str, str]]:
    """Stream-read the exact 1-based data row `one_based_row` from `orderFilled.csv` without loading the full file."""
    if one_based_row <= 0:
        raise RuntimeError(f"Invalid expected orders row index {one_based_row}")
    with open(orders_path, "r", encoding="utf-8", newline="") as fh:
        rdr = csv.reader(fh)
        header = next(rdr, None)
        if not header or "timestamp" not in header or "transactionHash" not in header:
            raise RuntimeError(f"Malformed orders CSV header in {orders_path}")
        for idx, row in enumerate(rdr, start=1):
            if idx == one_based_row:
                if len(row) != len(header):
                    raise RuntimeError(
                        f"Malformed orders CSV row {one_based_row} in {orders_path}: "
                        f"expected {len(header)} columns, got {len(row)}"
                    )
                return header, dict(zip(header, row))
    raise RuntimeError(
        f"Malformed process cursor {PROCESS_CURSOR_FILE}: committed row count ({one_based_row}) "
        f"exceeds data rows in {orders_path}; refusing to truncate or resume"
    )


def _orders_row_trade_amounts(ord_row: dict[str, str]) -> tuple[float, float]:
    """Derive exact `(usd_amount, token_amount)` matching `_processed_df` for cross-checking a row."""
    m_aid = str(ord_row.get("makerAssetId") or "").strip()
    m_amt = int(ord_row["makerAmountFilled"]) / 1e6
    t_amt = int(ord_row["takerAmountFilled"]) / 1e6
    if m_aid == "0":
        return m_amt, t_amt
    return t_amt, m_amt


def _validate_cursor_against_orders(
    orders_path: str,
    trades_path: str,
    trades_offset: int,
    saved: dict,
    expected_rows: int,
    trades_hdr_cols: list[str],
    trades_last_row: list[str],
) -> None:
    """Cross-check that 1-based row `expected_rows` in `orderFilled.csv` matches BOTH the cursor
    marker (`blockNumber`, `logIndex`, `transactionHash`, `timestamp`, `maker`, `taker`) AND the
    final committed trade row in `trades.csv` at `trades_offset` BEFORE truncating or resuming."""
    try:
        ord_hdr, ord_row = _read_orders_row_at(orders_path, expected_rows)
    except FileNotFoundError:
        return
    try:
        ord_ts = pd.to_datetime(int(ord_row["timestamp"]), unit="s")
    except Exception as exc:
        raise RuntimeError(f"Malformed timestamp at row {expected_rows} in {orders_path}") from exc
    exp_ts = saved.get("timestamp")
    if exp_ts is not None and ord_ts != pd.to_datetime(exp_ts):
        raise RuntimeError(
            f"Malformed process cursor {PROCESS_CURSOR_FILE}: orderFilled row {expected_rows} has "
            f"timestamp={ord_ts}, expected {exp_ts}; refusing to truncate or resume"
        )
    exp_tx = saved.get("transactionHash")
    if exp_tx and ord_row.get("transactionHash") != exp_tx:
        raise RuntimeError(
            f"Malformed process cursor {PROCESS_CURSOR_FILE}: orderFilled row {expected_rows} has "
            f"transactionHash={ord_row.get('transactionHash')!r}, expected {exp_tx!r}; refusing to truncate or resume"
        )
    for k_addr in ("maker", "taker"):
        exp_a = saved.get(k_addr)
        if exp_a and ord_row.get(k_addr) != exp_a:
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: orderFilled row {expected_rows} has "
                f"{k_addr}={ord_row.get(k_addr)!r}, expected {exp_a!r}; refusing to truncate or resume"
            )
    if (
        saved.get("blockNumber") is not None
        and saved.get("logIndex") is not None
        and "blockNumber" in ord_hdr
        and "logIndex" in ord_hdr
    ):
        try:
            ord_bn = int(ord_row["blockNumber"])
            ord_li = int(ord_row["logIndex"])
        except Exception as exc:
            raise RuntimeError(
                f"Malformed blockNumber/logIndex at row {expected_rows} in {orders_path}"
            ) from exc
        if ord_bn != int(saved["blockNumber"]) or ord_li != int(saved["logIndex"]):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: orderFilled row {expected_rows} is "
                f"({ord_bn}, {ord_li}), expected ({saved['blockNumber']}, {saved['logIndex']}); "
                "refusing to truncate or duplicate fills"
            )
    # Cross-check exact amounts/counterparties between orderFilled row N and trades.csv row N!
    if "maker" in trades_hdr_cols and trades_last_row[trades_hdr_cols.index("maker")] != ord_row.get("maker"):
        raise RuntimeError(
            f"Malformed process cursor {PROCESS_CURSOR_FILE}: trades.csv row {expected_rows} maker mismatch; "
            "refusing to truncate or resume"
        )
    if "taker" in trades_hdr_cols and trades_last_row[trades_hdr_cols.index("taker")] != ord_row.get("taker"):
        raise RuntimeError(
            f"Malformed process cursor {PROCESS_CURSOR_FILE}: trades.csv row {expected_rows} taker mismatch; "
            "refusing to truncate or resume"
        )
    if "usd_amount" in trades_hdr_cols and "token_amount" in trades_hdr_cols:
        try:
            exp_usd, exp_tok = _orders_row_trade_amounts(ord_row)
            got_usd = float(trades_last_row[trades_hdr_cols.index("usd_amount")])
            got_tok = float(trades_last_row[trades_hdr_cols.index("token_amount")])
        except Exception as exc:
            raise RuntimeError(
                f"Malformed trade amounts at byte {trades_offset} in {trades_path}"
            ) from exc
        if (
            not math.isfinite(got_usd)
            or not math.isfinite(got_tok)
            or abs(got_usd - exp_usd) > 1e-6
            or abs(got_tok - exp_tok) > 1e-6
        ):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: trades.csv row {expected_rows} amounts "
                f"({got_usd}, {got_tok}) contradict orderFilled row {expected_rows} ({exp_usd}, {exp_tok}); "
                "refusing to truncate or resume"
            )
    if "price" in trades_hdr_cols:
        raw_px = trades_last_row[trades_hdr_cols.index("price")]
        if raw_px != "":
            try:
                got_px = float(raw_px)
            except Exception as exc:
                raise RuntimeError(
                    f"Malformed trade price at byte {trades_offset} in {trades_path}"
                ) from exc
            if not math.isfinite(got_px):
                raise RuntimeError(
                    f"Malformed non-finite trade price ({raw_px!r}) at byte {trades_offset} in {trades_path}"
                )


def _validate_trades_csv_prefix(path: str, offset: int, saved: dict) -> int:
    """Verify header, newline row boundary, last committed row identity, row count, and exact
    1-to-1 alignment with `orderFilled.csv` at `offset` BEFORE truncation.

    Returns the verified committed row count in `[len(header), offset)`."""
    file_size = os.path.getsize(path)
    with open(path, "rb") as fh:
        header = fh.readline()
        if not header or not header.endswith(b"\n"):
            raise RuntimeError(f"Malformed CSV header in {path}; refusing to truncate")
        hdr_cols = next(csv.reader([header.decode("utf-8", errors="replace")]), [])
        if "timestamp" not in hdr_cols or "transactionHash" not in hdr_cols:
            raise RuntimeError(f"Malformed CSV header in {path}: missing required columns")
        if offset < len(header):
            raise RuntimeError(
                f"Malformed process cursor output_bytes ({offset}) is below CSV header length ({len(header)}) in {path}"
            )
        fh.seek(offset - 1)
        if fh.read(1) != b"\n":
            raise RuntimeError(
                f"Malformed process cursor output_bytes ({offset}) does not align to a row boundary in {path}"
            )

    has_marker = (saved.get("blockNumber") is not None and saved.get("logIndex") is not None) or bool(saved.get("transactionHash"))
    expected_rows = saved.get("output_rows")
    if not _is_strict_int(expected_rows):
        # Legacy pre-R6 checkpoints (e.g. 3ee0958) lack output_rows; _processed_df is strictly 1-to-1
        # with orderFilled.csv so orders_rows_processed gives the exact expected committed trade row count.
        expected_rows = saved.get("orders_rows_processed")
    elif _is_strict_int(saved.get("orders_rows_processed")) and expected_rows != saved["orders_rows_processed"]:
        raise RuntimeError(
            f"Malformed process cursor {PROCESS_CURSOR_FILE}: output_rows ({expected_rows}) "
            f"contradicts orders_rows_processed ({saved['orders_rows_processed']}); refusing to truncate"
        )
    if file_size > offset and not _is_strict_int(expected_rows):
        raise RuntimeError(
            f"Malformed process cursor {PROCESS_CURSOR_FILE}: refusing to truncate {path} from "
            f"{file_size:,} to {offset:,} bytes without committed row count proof "
            "(output_rows or orders_rows_processed)"
        )
    if offset == len(header):
        if expected_rows == 0 and not has_marker:
            return 0
        raise RuntimeError(
            f"Malformed process cursor {PROCESS_CURSOR_FILE}: output_bytes ({offset}) points to CSV header "
            "with zero committed trades; refusing to erase trades"
        )

    last_line = _read_last_line_before(path, offset).strip()
    if not last_line:
        raise RuntimeError(
            f"Malformed process cursor {PROCESS_CURSOR_FILE}: committed prefix ending at {offset} has empty trailing row"
        )
    row = next(csv.reader([last_line]), [])
    if len(row) != len(hdr_cols):
        raise RuntimeError(
            f"Malformed trades CSV row at byte {offset} in {path}: expected {len(hdr_cols)} columns, got {len(row)}"
        )

    expected_tx = saved.get("last_trade_tx_hash") or saved.get("transactionHash")
    row_tx = row[hdr_cols.index("transactionHash")]
    if expected_tx and row_tx != expected_tx:
        raise RuntimeError(
            f"Malformed process cursor {PROCESS_CURSOR_FILE}: committed prefix at {offset} ends at "
            f"transactionHash={row_tx!r}, expected {expected_tx!r}; refusing to truncate"
        )

    expected_ts = saved.get("last_trade_timestamp") or saved.get("timestamp")
    if expected_ts is not None:
        try:
            row_ts = pd.to_datetime(row[hdr_cols.index("timestamp")])
            exp_ts_dt = pd.to_datetime(expected_ts)
        except Exception as exc:
            raise RuntimeError(
                f"Malformed trades CSV timestamp at byte {offset} in {path}"
            ) from exc
        if row_ts != exp_ts_dt:
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: committed prefix at {offset} ends at "
                f"timestamp={row_ts}, expected {exp_ts_dt}; refusing to truncate"
            )

    actual_rows = _count_csv_data_rows(path, len(header), offset)
    if _is_strict_int(expected_rows):
        if actual_rows != expected_rows:
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: committed prefix at {offset} has "
                f"{actual_rows} rows, expected {expected_rows}; refusing to truncate"
            )
    elif actual_rows <= 0:
        raise RuntimeError(
            f"Malformed process cursor {PROCESS_CURSOR_FILE}: committed prefix at {offset} has zero rows"
        )
    if actual_rows > 0:
        _validate_cursor_against_orders(
            ORDERS_CSV, path, offset, saved, int(actual_rows), hdr_cols, row
        )
    return int(actual_rows)


def _last_processed_marker():
    has_cursor = True
    try:
        with open(PROCESS_CURSOR_FILE, encoding="utf-8") as f:
            saved = json.load(f)
    except FileNotFoundError:
        has_cursor = False
        saved = None
    except Exception as exc:
        raise RuntimeError(f"Unreadable process cursor {PROCESS_CURSOR_FILE}: {exc}") from exc

    if has_cursor:
        if not isinstance(saved, dict) or not saved:
            raise RuntimeError(f"Malformed process cursor {PROCESS_CURSOR_FILE}: empty or non-object")

        out_bytes = saved.get("output_bytes")
        if out_bytes is not None and (not _is_strict_int(out_bytes) or out_bytes < 0):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: invalid output_bytes={out_bytes!r}"
            )
        rows_proc = saved.get("orders_rows_processed")
        if rows_proc is not None and (not _is_strict_int(rows_proc) or rows_proc < 0):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: invalid orders_rows_processed={rows_proc!r}"
            )
        out_rows = saved.get("output_rows")
        if out_rows is not None and (not _is_strict_int(out_rows) or out_rows < 0):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: invalid output_rows={out_rows!r}"
            )
        if _is_strict_int(rows_proc) and _is_strict_int(out_rows) and rows_proc != out_rows:
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: output_rows ({out_rows}) "
                f"contradicts orders_rows_processed ({rows_proc}); refusing to truncate"
            )
        blk = saved.get("blockNumber")
        lidx = saved.get("logIndex")
        if blk is not None and (not _is_strict_int(blk) or blk < 0):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: invalid blockNumber={blk!r}"
            )
        if lidx is not None and (not _is_strict_int(lidx) or lidx < 0):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: invalid logIndex={lidx!r}"
            )
        if (blk is None) != (lidx is None):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: blockNumber and logIndex must both be set"
            )
        tx = saved.get("transactionHash")
        if tx is not None and (not isinstance(tx, str) or not tx.strip()):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: invalid transactionHash={tx!r}"
            )
        last_trade_tx = saved.get("last_trade_tx_hash")
        if last_trade_tx is not None and (not isinstance(last_trade_tx, str) or not last_trade_tx.strip()):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: invalid last_trade_tx_hash={last_trade_tx!r}"
            )

        has_resume_marker = (blk is not None and lidx is not None) or bool(tx)
        has_last_trade_meta = (last_trade_tx is not None) or (saved.get("last_trade_timestamp") is not None)
        is_initial_empty = (
            out_bytes == 0
            and rows_proc == 0
            and (out_rows is None or out_rows == 0)
            and not has_resume_marker
            and not has_last_trade_meta
        )
        if not is_initial_empty and not has_resume_marker:
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: missing resume marker"
            )
        if has_resume_marker:
            if out_bytes == 0:
                raise RuntimeError(
                    f"Malformed process cursor {PROCESS_CURSOR_FILE}: output_bytes=0 contradicts committed resume marker"
                )
            if rows_proc is not None and rows_proc == 0:
                raise RuntimeError(
                    f"Malformed process cursor {PROCESS_CURSOR_FILE}: orders_rows_processed=0 contradicts resume marker"
                )
            if out_rows is not None and out_rows == 0:
                raise RuntimeError(
                    f"Malformed process cursor {PROCESS_CURSOR_FILE}: output_rows=0 contradicts committed resume marker"
                )
            if saved.get("timestamp") is None:
                raise RuntimeError(
                    f"Malformed process cursor {PROCESS_CURSOR_FILE}: resume marker missing timestamp"
                )
            if not isinstance(tx, str) or not tx.strip():
                raise RuntimeError(
                    f"Malformed process cursor {PROCESS_CURSOR_FILE}: resume marker missing transactionHash"
                )
            if blk is None:
                for k_addr in ("maker", "taker"):
                    v_addr = saved.get(k_addr)
                    if not isinstance(v_addr, str) or not v_addr.strip():
                        raise RuntimeError(
                            f"Malformed process cursor {PROCESS_CURSOR_FILE}: legacy marker missing {k_addr}"
                        )
        elif out_bytes == 0 and (
            (rows_proc is not None and rows_proc > 0)
            or (out_rows is not None and out_rows > 0)
            or has_last_trade_meta
        ):
            raise RuntimeError(
                f"Malformed process cursor {PROCESS_CURSOR_FILE}: output_bytes=0 contradicts committed row metadata"
            )
        if saved.get("timestamp") is not None:
            try:
                saved["timestamp"] = pd.to_datetime(saved["timestamp"])
            except Exception as exc:
                raise RuntimeError(
                    f"Malformed process cursor {PROCESS_CURSOR_FILE}: invalid timestamp"
                ) from exc
        if saved.get("last_trade_timestamp") is not None:
            try:
                saved["last_trade_timestamp"] = pd.to_datetime(saved["last_trade_timestamp"])
            except Exception as exc:
                raise RuntimeError(
                    f"Malformed process cursor {PROCESS_CURSOR_FILE}: invalid last_trade_timestamp"
                ) from exc

        # Validate & reconcile output_bytes strictly AFTER validating the entire marker AND committed CSV prefix!
        trades_missing = False
        cur_size = 0
        try:
            cur_size = os.path.getsize(TRADES_CSV)
        except FileNotFoundError:
            trades_missing = True
        except OSError as exc:
            raise RuntimeError(f"Unreadable trades CSV {TRADES_CSV}: {exc}") from exc

        verified_rows: int | None = None
        if out_bytes is not None:
            if trades_missing:
                if out_bytes > 0:
                    raise RuntimeError(
                        f"{TRADES_CSV} is missing while cursor expects {out_bytes:,} committed bytes"
                    )
            else:
                if cur_size < out_bytes:
                    raise RuntimeError(
                        f"{TRADES_CSV} ({cur_size:,} bytes) is shorter than committed cursor "
                        f"({out_bytes:,} bytes); refusing to resume over truncated output"
                    )
                if out_bytes > 0:
                    verified_rows = _validate_trades_csv_prefix(TRADES_CSV, out_bytes, saved)
                if cur_size > out_bytes:
                    os.truncate(TRADES_CSV, out_bytes)
                    print(f"Discarded {cur_size - out_bytes:,} uncommitted bytes from {TRADES_CSV}")
            if is_initial_empty:
                return None

        if trades_missing:
            raise RuntimeError(
                f"{TRADES_CSV} is missing while process cursor {PROCESS_CURSOR_FILE} has committed marker"
            )
        if out_bytes is None:
            verified_rows = _validate_trades_csv_prefix(TRADES_CSV, cur_size, saved)
        # Upgrade legacy 3ee0958 checkpoints (with output_bytes + resume marker but lacking row counts)
        # so resume uses the exact verified 1-based row offset instead of scanning same-tx fills!
        if verified_rows is not None and verified_rows > 0:
            if not _is_strict_int(saved.get("output_rows")):
                saved["output_rows"] = verified_rows
                saved["_migrated_counts"] = True
            if not _is_strict_int(saved.get("orders_rows_processed")):
                saved["orders_rows_processed"] = verified_rows
                saved["_migrated_counts"] = True
        return saved

    # Legacy recovery with NO process_cursor.json: never silently fall back to row 0 on a torn or malformed trades.csv!
    try:
        file_size = os.path.getsize(TRADES_CSV)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise RuntimeError(f"Unreadable trades CSV {TRADES_CSV}: {exc}") from exc
    if file_size == 0:
        return None
    with open(TRADES_CSV, "rb") as fh:
        header = fh.readline()
        if not header or not header.endswith(b"\n"):
            raise RuntimeError(
                f"Malformed CSV header in {TRADES_CSV} without {PROCESS_CURSOR_FILE}; refusing to reprocess from beginning"
            )
        hdr_cols = next(csv.reader([header.decode("utf-8", errors="replace")]), [])
        for req_col in ("timestamp", "maker", "taker", "transactionHash"):
            if req_col not in hdr_cols:
                raise RuntimeError(
                    f"Malformed CSV header in {TRADES_CSV} without {PROCESS_CURSOR_FILE}: missing {req_col}"
                )
        if file_size == len(header):
            return None  # header-only file
        fh.seek(file_size - 1)
        if fh.read(1) != b"\n":
            raise RuntimeError(
                f"Malformed torn final row in {TRADES_CSV} without {PROCESS_CURSOR_FILE}: "
                "file does not end with newline; refusing to reprocess from beginning"
            )
    # Inspect the exact final physical line before EOF (do not skip trailing blank lines!)
    with open(TRADES_CSV, "rb") as fh:
        pos = file_size - 1
        buf = b""
        while pos > 0:
            step = min(4096, pos)
            pos -= step
            fh.seek(pos)
            buf = fh.read(step) + buf
            nl = buf.rfind(b"\n")
            if nl != -1:
                raw_last = buf[nl + 1:]
                break
        else:
            raw_last = buf
    last_line = raw_last.rstrip(b"\r").decode("utf-8", errors="replace")
    if not last_line.strip():
        raise RuntimeError(
            f"Malformed trailing blank line in {TRADES_CSV} without {PROCESS_CURSOR_FILE}; "
            "refusing to reprocess from beginning"
        )
    parts = next(csv.reader([last_line]), [])
    if len(parts) != len(hdr_cols):
        raise RuntimeError(
            f"Malformed torn final row in {TRADES_CSV} without {PROCESS_CURSOR_FILE}: "
            f"expected {len(hdr_cols)} columns, got {len(parts)}; refusing to reprocess from beginning"
        )
    raw_ts = parts[hdr_cols.index("timestamp")].strip()
    raw_tx = parts[hdr_cols.index("transactionHash")].strip()
    raw_maker = parts[hdr_cols.index("maker")].strip()
    raw_taker = parts[hdr_cols.index("taker")].strip()
    if not raw_ts or not raw_tx or not raw_maker or not raw_taker:
        raise RuntimeError(
            f"Malformed final row in {TRADES_CSV} without {PROCESS_CURSOR_FILE}: "
            "missing required trade fields; refusing to reprocess from beginning"
        )
    try:
        parsed_ts = pd.to_datetime(raw_ts)
    except Exception as exc:
        raise RuntimeError(
            f"Malformed timestamp ({raw_ts!r}) in final row of {TRADES_CSV} without {PROCESS_CURSOR_FILE}; "
            "refusing to reprocess from beginning"
        ) from exc
    marker = {
        "timestamp": parsed_ts,
        "transactionHash": raw_tx,
        "maker": raw_maker,
        "taker": raw_taker,
    }
    verified_rows = _validate_trades_csv_prefix(TRADES_CSV, file_size, marker)
    marker["output_rows"] = verified_rows
    marker["orders_rows_processed"] = verified_rows
    marker["_migrated_counts"] = True
    return marker


def _discover_missing_tokens(markets_df: pl.DataFrame) -> None:
    """Scan orderFilled.csv for asset IDs not present in markets and fetch them.

    Uses a lazy polars scan (two columns only) so finding the distinct traded
    tokens across tens of millions of rows takes seconds, not a Python row loop.
    """
    lf = pl.scan_csv(
        ORDERS_CSV,
        schema_overrides={"makerAssetId": pl.Utf8, "takerAssetId": pl.Utf8},
    )
    maker = lf.select("makerAssetId").filter(pl.col("makerAssetId") != "0").unique().collect()
    taker = lf.select("takerAssetId").filter(pl.col("takerAssetId") != "0").unique().collect()
    trade_asset_ids = set(maker["makerAssetId"].to_list()) | set(taker["takerAssetId"].to_list())

    existing = set()
    for col in ("token1", "token2", "pos_token1", "pos_token2"):
        if col in markets_df.columns:
            existing.update(markets_df[col].drop_nulls().to_list())

    missing = sorted(trade_asset_ids - existing)
    if missing:
        print(f"🔍 {len(missing)} tokens not in markets.csv — fetching (batched) from Gamma")
        update_missing_tokens(missing)
    else:
        print("✅ All markets present")


def _match_marker(chunk: pl.DataFrame, last: dict) -> int | None:
    """Return the row index in `chunk` matching the last-processed marker, or None.

    Prefers the globally unique `(blockNumber, logIndex)` key whenever present so
    repeated `(transactionHash, maker, taker)` fills in the same transaction never
    replay committed rows. On legacy 8-column CSVs without `blockNumber`/`logIndex`,
    matches the LAST occurrence in the chunk (never the first)."""
    if (
        last.get("blockNumber") is not None
        and last.get("logIndex") is not None
        and "blockNumber" in chunk.columns
        and "logIndex" in chunk.columns
    ):
        mask = chunk.with_row_index().filter(
            (pl.col("blockNumber") == int(last["blockNumber"]))
            & (pl.col("logIndex") == int(last["logIndex"]))
        )
        if mask.is_empty():
            return None
        return int(mask.row(-1)[0])

    cond = (
        (pl.col("timestamp") == last["timestamp"])
        & (pl.col("transactionHash") == last["transactionHash"])
        & (pl.col("maker") == last["maker"])
        & (pl.col("taker") == last["taker"])
    )
    mask = chunk.with_row_index().filter(cond)
    if mask.is_empty():
        return None
    return int(mask.row(-1)[0])


def _accumulate(reader, target_rows: int):
    """Pull batches from the polars batched reader until we have at least
    `target_rows` rows, or the reader is exhausted. polars's batch_size is
    an I/O hint, not a row count — without this we get hundreds of tiny
    chunks and pay the join setup cost repeatedly.
    """
    parts: list = []
    rows = 0
    while rows < target_rows:
        batches = reader.next_batches(1)
        if not batches:
            break
        parts.append(batches[0])
        rows += len(batches[0])
    if not parts:
        return None
    return parts[0] if len(parts) == 1 else pl.concat(parts)


def _write_chunk(trades: pl.DataFrame, first_write: bool) -> int:
    os.makedirs(os.path.dirname(TRADES_CSV) or ".", exist_ok=True)
    if first_write and (not os.path.isfile(TRADES_CSV) or os.path.getsize(TRADES_CSV) == 0):
        with open(TRADES_CSV, mode="wb") as f:
            trades.write_csv(f)
            f.flush()
            os.fsync(f.fileno())
            return os.fstat(f.fileno()).st_size
    with open(TRADES_CSV, mode="ab") as f:
        trades.write_csv(f, include_header=False)
        f.flush()
        os.fsync(f.fileno())
        return os.fstat(f.fileno()).st_size


def process_live() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)  # live progress when piped
    print("=" * 60)
    print("🔄 Processing trades")
    print("=" * 60)

    if not os.path.exists(ORDERS_CSV):
        print(f"⚠ {ORDERS_CSV} not found — run update_chain() first")
        return

    last = _last_processed_marker()
    if last:
        print(f"📍 Resuming after {last['timestamp']}  ({last['transactionHash'][:16]}…)")
        needs_migration = (not _is_strict_int(last.get("output_bytes"))) or bool(last.pop("_migrated_counts", False))
        if os.path.isfile(TRADES_CSV) and needs_migration:
            # Migrate pre-80268d6 / 3ee0958 cursor (or legacy trades.csv without cursor) to record
            # committed output_bytes + verified row counts BEFORE appending any new rows so an
            # interrupt on the first append after upgrade truncates cleanly and resumes at the exact row offset.
            migrated = dict(last)
            if migrated.get("timestamp") is not None:
                migrated["timestamp"] = str(migrated["timestamp"])
            if migrated.get("last_trade_timestamp") is not None:
                migrated["last_trade_timestamp"] = str(migrated["last_trade_timestamp"])
            if not _is_strict_int(migrated.get("output_bytes")):
                migrated["output_bytes"] = os.path.getsize(TRADES_CSV)
            if not _is_strict_int(migrated.get("output_rows")):
                with open(TRADES_CSV, "rb") as _hf:
                    _hdr_len = len(_hf.readline())
                migrated["output_rows"] = _count_csv_data_rows(TRADES_CSV, _hdr_len, migrated["output_bytes"])
            if not _is_strict_int(migrated.get("orders_rows_processed")):
                migrated["orders_rows_processed"] = migrated["output_rows"]
            # Cross-validate the migrated row count & last trade row against orderFilled.csv BEFORE saving!
            _validate_trades_csv_prefix(TRADES_CSV, migrated["output_bytes"], migrated)
            _save_process_cursor(migrated)
            last["output_bytes"] = migrated["output_bytes"]
            last["output_rows"] = migrated["output_rows"]
            last["orders_rows_processed"] = migrated["orders_rows_processed"]
    else:
        print("⚠ No existing trades.csv — processing from beginning")

    # Streaming discovery pass (already low-memory via DictReader). Run first so
    # update_missing_tokens populates missing_markets.csv before we load markets.
    markets_df = get_lean_markets()
    _discover_missing_tokens(markets_df)
    markets_df = get_lean_markets()  # reload if backfilled

    os.makedirs("processed", exist_ok=True)

    overrides = {"makerAssetId": pl.Utf8, "takerAssetId": pl.Utf8}

    # Single reader path for both modes. CHUNK_SIZE=0 means "load everything"
    # (accumulate all batches into one before processing). >0 streams per-chunk.
    # Use a big batch_size as an I/O hint — polars treats it as a ceiling, not target.
    target_per_chunk = CHUNK_SIZE if CHUNK_SIZE > 0 else sys.maxsize
    reader = pl.read_csv_batched(
        ORDERS_CSV,
        schema_overrides=overrides,
        batch_size=CHUNK_SIZE if CHUNK_SIZE > 0 else 100_000,
    )

    if CHUNK_SIZE > 0:
        print(f"⚙️  Streaming in chunks of {CHUNK_SIZE:,} rows")
    else:
        print("⚙️  Loading all order events (chunking disabled)")

    resumed = last is None
    total_written = 0
    first_write = (not os.path.isfile(TRADES_CSV)) or (os.path.getsize(TRADES_CSV) == 0)
    rows_seen = 0
    committed_output_rows = 0
    last_trade_tx_hash = None
    last_trade_timestamp = None
    if last is not None:
        if _is_strict_int(last.get("output_rows")):
            committed_output_rows = int(last["output_rows"])
        elif os.path.isfile(TRADES_CSV) and os.path.getsize(TRADES_CSV) > 0:
            with open(TRADES_CSV, "rb") as _hf:
                _hdr_len = len(_hf.readline())
            committed_output_rows = _count_csv_data_rows(TRADES_CSV, _hdr_len, os.path.getsize(TRADES_CSV))
        last_trade_tx_hash = last.get("last_trade_tx_hash") or last.get("transactionHash")
        if last.get("last_trade_timestamp") is not None:
            last_trade_timestamp = str(last["last_trade_timestamp"])
        elif last.get("timestamp") is not None:
            last_trade_timestamp = str(last["timestamp"])

    while True:
        chunk = _accumulate(reader, target_per_chunk)
        if chunk is None:
            break
        chunk_len = len(chunk)
        chunk = chunk.with_columns(
            pl.from_epoch(pl.col("timestamp"), time_unit="s").alias("timestamp")
        )
        if not resumed:
            target_offset = last.get("orders_rows_processed")
            if not _is_strict_int(target_offset):
                target_offset = last.get("output_rows")
            if _is_strict_int(target_offset) and target_offset > 0:
                if rows_seen + chunk_len < target_offset:
                    rows_seen += chunk_len
                    continue
                marker_idx = target_offset - rows_seen - 1
                if not (0 <= marker_idx < chunk_len):
                    raise RuntimeError(
                        f"Malformed process cursor {PROCESS_CURSOR_FILE}: target row offset {target_offset} "
                        f"out of chunk bounds [{rows_seen}, {rows_seen + chunk_len})"
                    )
                row_at = chunk.row(marker_idx, named=True)
                ok_row = (
                    row_at.get("transactionHash") == last.get("transactionHash")
                    and (last.get("maker") is None or row_at.get("maker") == last.get("maker"))
                    and (last.get("taker") is None or row_at.get("taker") == last.get("taker"))
                )
                if (
                    ok_row
                    and last.get("blockNumber") is not None
                    and last.get("logIndex") is not None
                    and "blockNumber" in chunk.columns
                    and "logIndex" in chunk.columns
                ):
                    ok_row = (
                        int(row_at["blockNumber"]) == int(last["blockNumber"])
                        and int(row_at["logIndex"]) == int(last["logIndex"])
                    )
                if not ok_row:
                    raise RuntimeError(
                        f"Malformed process cursor {PROCESS_CURSOR_FILE}: orderFilled row {target_offset} "
                        "does not match committed cursor marker; refusing to skip or duplicate fills"
                    )
                chunk = chunk.slice(marker_idx + 1)
                resumed = True
                rows_seen += chunk_len
                if chunk.is_empty():
                    continue
            else:
                marker_idx = _match_marker(chunk, last)
                rows_seen += chunk_len
                if marker_idx is None:
                    continue  # marker not in this chunk, skip entirely
                chunk = chunk.slice(marker_idx + 1)
                resumed = True
                if chunk.is_empty():
                    continue
        else:
            rows_seen += chunk_len

        last_src = chunk.row(-1, named=True)
        trades_chunk = _processed_df(chunk, markets_df)
        if first_write and last is None and not os.path.isfile(PROCESS_CURSOR_FILE):
            # Checkpoint 0 committed output bytes before writing the very first chunk so
            # an interrupt between write and cursor rename truncates the uncommitted tail.
            _save_process_cursor({"output_bytes": 0, "orders_rows_processed": 0})
        committed_bytes = _write_chunk(trades_chunk, first_write=first_write)
        first_write = False
        total_written += len(trades_chunk)
        committed_output_rows += len(trades_chunk)
        if len(trades_chunk) > 0:
            last_trade_tx_hash = str(trades_chunk["transactionHash"][-1])
            last_trade_timestamp = str(trades_chunk["timestamp"][-1])
        cursor_payload = {
            "timestamp": str(last_src["timestamp"]),
            "transactionHash": str(last_src["transactionHash"]),
            "maker": str(last_src["maker"]),
            "taker": str(last_src["taker"]),
            "orders_rows_processed": rows_seen,
            "output_bytes": committed_bytes,
            "output_rows": committed_output_rows,
        }
        if last_trade_tx_hash:
            cursor_payload["last_trade_tx_hash"] = last_trade_tx_hash
        if last_trade_timestamp:
            cursor_payload["last_trade_timestamp"] = last_trade_timestamp
        if last_src.get("blockNumber") is not None and str(last_src.get("blockNumber")) != "":
            cursor_payload["blockNumber"] = int(last_src["blockNumber"])
        if last_src.get("logIndex") is not None and str(last_src.get("logIndex")) != "":
            cursor_payload["logIndex"] = int(last_src["logIndex"])
        _save_process_cursor(cursor_payload)
        if CHUNK_SIZE > 0:
            print(f"  +{len(trades_chunk):,} rows  (total: {total_written:,})")

    if not resumed:
        print("⚠ Last-processed marker not found anywhere; nothing written")
    else:
        print(f"✓ Done. Wrote {total_written:,} rows → {TRADES_CSV}")

    print("=" * 60)
    print("✅ Done")
    print("=" * 60)


if __name__ == "__main__":
    process_live()
