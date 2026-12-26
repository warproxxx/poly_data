"""
Polymarket On-Chain OrderFilled Event Reader (HyperSync — CTF V2, Neg Risk V2, Exchange V3).

Streams OrderFilled logs across ALL THREE active Polymarket exchange contracts on Polygon
via Envio's HyperSync and writes them to data/orderFilled.csv with v1-compatible columns
so process_live.py and downstream notebooks work unchanged:

    timestamp, maker, makerAssetId, makerAmountFilled,
    taker, takerAssetId, takerAmountFilled, transactionHash

Tracked contracts (all three emit the identical OrderFilled signature and ABI):
  - CTF Exchange V2:      0xe111180000d2663c0091e4f400237545b87b996b
  - Neg Risk Exchange V2: 0xe2222d279d744050d28e00520010520000310f59
  - Exchange V3:          0xe3333700ca9d93003f00f0f71f8515005f6c00aa

HyperSync returns block timestamps inline with logs, so there's no separate
eth_getBlock pass. Cursor state is persisted atomically in data/cursor_state.json.
Upgrading from an older single-contract cursor automatically catches up newly added
contracts (Neg Risk V2 & Exchange V3) up to the saved cursor before resuming all three.
"""

import asyncio
import csv
import json
import os
import sys
from datetime import datetime, timezone
from typing import Iterable, Optional, Sequence

import hypersync
from dotenv import load_dotenv
from eth_abi import decode as abi_decode
from eth_utils import keccak
from hypersync import (
    BlockField,
    ClientConfig,
    FieldSelection,
    LogField,
    LogSelection,
    Query,
    StreamConfig,
)

load_dotenv()

# Polymarket Polygon exchange contracts (all share the exact same OrderFilled ABI):
# - CTF Exchange V2 & Neg Risk Exchange V2: deployed 2026-03-31, migration 2026-04-28
# - Exchange V3 (Protocol V2): canary Oct 2026, primary migration Nov 2026
CTF_EXCHANGE_V2 = "0xe111180000d2663c0091e4f400237545b87b996b"
NEGRISK_EXCHANGE_V2 = "0xe2222d279d744050d28e00520010520000310f59"
EXCHANGE_V3 = "0xe3333700ca9d93003f00f0f71f8515005f6c00aa"

EXCHANGE_CONTRACTS = (
    CTF_EXCHANGE_V2,
    NEGRISK_EXCHANGE_V2,
    EXCHANGE_V3,
)
EXCHANGE_ADDRESSES = frozenset(EXCHANGE_CONTRACTS)

V2_GENESIS_BLOCK = 84_902_353

# OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)
# Identical topic0 & ABI across CTF V2, Neg Risk V2, and Exchange V3:
# 3 indexed params (orderHash, maker, taker) + 7 in data.
ORDERFILLED_TOPIC = "0x" + keccak(
    text=(
        "OrderFilled(bytes32,address,address,uint8,uint256,"
        "uint256,uint256,uint256,bytes32,bytes32)"
    )
).hex()
_DATA_TYPES = ["uint8", "uint256", "uint256", "uint256", "uint256", "bytes32", "bytes32"]

OUTPUT_DIR = "data"
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "orderFilled.csv")
CURSOR_FILE = os.path.join(OUTPUT_DIR, "cursor_state.json")

# Reorg-safety buffer for Polygon.
CONFIRMATIONS = 20

DEFAULT_URL = "https://polygon.hypersync.xyz"

COLUMNS = [
    "timestamp",
    "maker",
    "makerAssetId",
    "makerAmountFilled",
    "taker",
    "takerAssetId",
    "takerAmountFilled",
    "transactionHash",
    "blockNumber",
    "logIndex",
]


def _normalize_exchanges(addresses: Optional[Iterable[str]]) -> list[str]:
    if not addresses:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for a in addresses:
        s = str(a).strip().lower()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def _is_strict_int(val) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


# Bounded sliding overlap window (in blocks) for cross-batch log deduplication.
# Keeps `_stream_range` memory O(1) across multi-million-row runs while still
# deduplicating adjacent overlapping batches and rejecting conflicting payloads.
_OVERLAP_DEDUP_BLOCKS = 64


def _load_cursor_state() -> dict:
    """Load full cursor state (last_block, csv_bytes, covered exchanges, pending backfill).

    Legacy cursor_state.json files without an `exchanges` key were written when only
    CTF_EXCHANGE_V2 was queried, so we treat their covered set as `[CTF_EXCHANGE_V2]`
    and automatically catch up Neg Risk V2 + Exchange V3 up to `last_block - 1`.
    """
    try:
        with open(CURSOR_FILE) as f:
            state = json.load(f)
    except FileNotFoundError:
        return {
            "last_block": V2_GENESIS_BLOCK,
            "csv_bytes": None,
            "exchanges": list(EXCHANGE_CONTRACTS),
            "backfill": None,
            "below_genesis_cursor": False,
        }
    except Exception as exc:
        raise RuntimeError(f"Unreadable cursor file {CURSOR_FILE}: {exc}") from exc

    if not isinstance(state, dict) or "last_block" not in state:
        raise RuntimeError(f"Malformed cursor file {CURSOR_FILE}: missing last_block")
    last = state.get("last_block")
    if not _is_strict_int(last) or last < 0:
        raise RuntimeError(f"Malformed cursor file {CURSOR_FILE}: invalid last_block={last!r}")
    cb = state.get("csv_bytes")
    if cb is not None and (not _is_strict_int(cb) or cb < 0):
        raise RuntimeError(f"Malformed cursor file {CURSOR_FILE}: invalid csv_bytes={cb!r}")
    raw_ex = state.get("exchanges")
    if raw_ex is not None:
        if not isinstance(raw_ex, list) or not raw_ex or not all(isinstance(x, str) and x.strip() for x in raw_ex):
            raise RuntimeError(f"Malformed cursor file {CURSOR_FILE}: invalid exchanges={raw_ex!r}")
        covered = _normalize_exchanges(raw_ex)
    else:
        # Legacy single-contract cursor only covered CTF_EXCHANGE_V2.
        covered = [CTF_EXCHANGE_V2]
    bf = state.get("backfill")
    norm_bf = None
    if bf is not None:
        if not isinstance(bf, dict):
            raise RuntimeError(f"Malformed cursor file {CURSOR_FILE}: invalid backfill")
        bf_next = bf.get("next_block")
        bf_to = bf.get("to_block")
        bf_addrs_raw = bf.get("addresses")
        if (
            not _is_strict_int(bf_next)
            or bf_next < V2_GENESIS_BLOCK
            or not _is_strict_int(bf_to)
            or bf_to < V2_GENESIS_BLOCK
            or not isinstance(bf_addrs_raw, list)
            or not bf_addrs_raw
            or not all(isinstance(a, str) and a.strip() for a in bf_addrs_raw)
        ):
            raise RuntimeError(f"Malformed cursor file {CURSOR_FILE}: invalid backfill fields")
        bf_addrs = _normalize_exchanges(bf_addrs_raw)
        unknown_bf = [a for a in bf_addrs if a not in EXCHANGE_ADDRESSES]
        if unknown_bf:
            raise RuntimeError(
                f"Malformed cursor file {CURSOR_FILE}: unknown backfill exchange address(es) {unknown_bf!r}"
            )
        if last >= V2_GENESIS_BLOCK:
            # Reject impossible catch-up bounds that would skip missing history or overlap main pass!
            if last <= V2_GENESIS_BLOCK or bf_to >= last or bf_next > last or bf_next > bf_to + 1:
                raise RuntimeError(
                    f"Malformed cursor file {CURSOR_FILE}: invalid backfill bounds "
                    f"(next_block={bf_next}, to_block={bf_to}, last_block={last})"
                )
        norm_bf = {"addresses": bf_addrs, "next_block": bf_next, "to_block": bf_to}
    if last >= V2_GENESIS_BLOCK:
        if cb is not None and cb == 0:
            raise RuntimeError(f"Malformed cursor file {CURSOR_FILE}: csv_bytes=0 is below CSV header size")
        return {
            "last_block": last,
            "csv_bytes": cb,
            "exchanges": covered,
            "backfill": norm_bf,
            "below_genesis_cursor": False,
            "has_cursor": True,
        }
    return {
        "last_block": V2_GENESIS_BLOCK,
        "csv_bytes": None,
        "exchanges": list(EXCHANGE_CONTRACTS),
        "backfill": None,
        "below_genesis_cursor": True,
        "has_cursor": True,
    }


def _read_last_line_before(path: str, offset: int) -> str:
    """Read the last non-empty CSV line ending strictly at byte `offset`."""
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


def _read_first_line_at(path: str, offset: int) -> tuple[str, bool]:
    """Read the first line starting at byte `offset`; returns `(line_text, newline_terminated)`."""
    with open(path, "rb") as fh:
        fh.seek(offset)
        raw = fh.readline()
    if not raw:
        return "", False
    return raw.rstrip(b"\r\n").decode("utf-8", errors="replace"), raw.endswith(b"\n")


def _validate_csv_boundary(
    path: str,
    offset: Optional[int] = None,
    *,
    start_block: Optional[int] = None,
    backfill_plan: Optional[dict] = None,
    legacy_no_offset: bool = False,
) -> list[str]:
    """Verify exact CSV schema (8- or 10-column), newline row boundary, final committed row, and
    uncommitted tail block boundaries at `offset` (or EOF) BEFORE appending or truncating.

    Rejects any ambiguous recovery boundary:
    - 8-column legacy CSVs lack `blockNumber`/`logIndex`, so neither truncation past `offset` nor
      adopting an offset-less cursor onto a non-empty CSV can be proven safe.
    - 10-column CSVs never truncate any complete row with `blockNumber < start_block` (even when a
      partial-exchange `backfill_plan` is pending, because `orderFilled.csv` has no exchange column
      and rows `< start_block` may belong to already-covered exchanges that will not be replayed)."""
    file_size = os.path.getsize(path)
    end_off = file_size if offset is None else offset
    with open(path, "rb") as fh:
        header = fh.readline()
        if not header or not header.endswith(b"\n"):
            raise RuntimeError(f"Malformed CSV header in {path}; refusing to resume or truncate")
        hdr_cols = next(csv.reader([header.decode("utf-8", errors="replace")]), [])
        if hdr_cols != COLUMNS and hdr_cols != COLUMNS[:8]:
            raise RuntimeError(
                f"Malformed CSV header in {path}: expected exact 8-column or 10-column schema, got {hdr_cols!r}"
            )
        if end_off < len(header):
            raise RuntimeError(
                f"Malformed cursor csv_bytes ({end_off}) is below CSV header length ({len(header)}) in {path}"
            )
        fh.seek(end_off - 1)
        if fh.read(1) != b"\n":
            raise RuntimeError(
                f"Malformed cursor csv_bytes ({end_off}) does not align to a row boundary in {path}"
            )
    has_blk_col = ("blockNumber" in hdr_cols and "logIndex" in hdr_cols)
    blk_idx = hdr_cols.index("blockNumber") if has_blk_col else -1
    if not has_blk_col:
        if file_size > end_off:
            raise RuntimeError(
                f"Ambiguous recovery boundary in legacy 8-column CSV {path}: refusing to truncate "
                f"{file_size - end_off:,} bytes past csv_bytes={end_off:,} without blockNumber/logIndex proof"
            )
        if legacy_no_offset and end_off > len(header):
            raise RuntimeError(
                f"Ambiguous recovery boundary in legacy 8-column CSV {path}: cursor lacks csv_bytes "
                f"and CSV lacks blockNumber/logIndex to prove no interrupted fill exists at/after block {start_block}"
            )
    if end_off > len(header):
        last_line = _read_last_line_before(path, end_off).strip()
        if not last_line:
            raise RuntimeError(f"Malformed CSV in {path}: empty trailing row before byte {end_off}")
        row = next(csv.reader([last_line]), [])
        if len(row) != len(hdr_cols):
            raise RuntimeError(
                f"Malformed CSV in {path}: torn final row before byte {end_off} "
                f"(expected {len(hdr_cols)} columns, got {len(row)})"
            )
        if has_blk_col and start_block is not None:
            try:
                last_bn = int(row[blk_idx])
            except Exception as exc:
                raise RuntimeError(
                    f"Malformed CSV in {path}: non-integer blockNumber before byte {end_off}"
                ) from exc
            if last_bn >= start_block:
                raise RuntimeError(
                    f"Malformed cursor / uncommitted tail in {path}: final row blockNumber={last_bn} >= "
                    f"cursor last_block={start_block}; refusing to adopt uncommitted rows and duplicate fills"
                )
            if legacy_no_offset and isinstance(backfill_plan, dict) and backfill_plan.get("from_block") is not None:
                bf_from_chk = int(backfill_plan["from_block"])
                if last_bn >= bf_from_chk:
                    raise RuntimeError(
                        f"Ambiguous offset-less recovery boundary in {path}: final row blockNumber={last_bn} >= "
                        f"pending backfill from_block={bf_from_chk}; refusing to adopt potentially uncommitted catch-up fills"
                    )
            if legacy_no_offset:
                # Full streaming scan of interior rows on offset-less recovery: a higher interior block
                # before a lower final row must never bypass start_block / pending backfill boundary checks!
                bf_from_chk = (
                    int(backfill_plan["from_block"])
                    if isinstance(backfill_plan, dict) and backfill_plan.get("from_block") is not None
                    else None
                )
                with open(path, "r", encoding="utf-8", newline="") as scan_fh:
                    scan_rdr = csv.reader(scan_fh)
                    next(scan_rdr, None)  # skip already-validated header
                    for row_num, srow in enumerate(scan_rdr, start=1):
                        if len(srow) != len(hdr_cols):
                            raise RuntimeError(
                                f"Malformed CSV row {row_num} in {path}: expected {len(hdr_cols)} columns, got {len(srow)}"
                            )
                        try:
                            sbn = int(srow[blk_idx])
                        except Exception as exc:
                            raise RuntimeError(
                                f"Malformed CSV row {row_num} in {path}: non-integer blockNumber"
                            ) from exc
                        if sbn >= start_block:
                            raise RuntimeError(
                                f"Malformed cursor / uncommitted row in {path}: row {row_num} has blockNumber={sbn} >= "
                                f"cursor last_block={start_block}; refusing to adopt offset-less CSV and duplicate fills"
                            )
                        if bf_from_chk is not None and sbn >= bf_from_chk:
                            raise RuntimeError(
                                f"Ambiguous offset-less recovery boundary in {path}: row {row_num} has blockNumber={sbn} >= "
                                f"pending backfill from_block={bf_from_chk}; refusing to adopt potentially uncommitted catch-up fills"
                            )
    if file_size > end_off and has_blk_col and start_block is not None:
        # Inspect EVERY line in the tail `[end_off, file_size)` before truncating!
        # Any complete row with `blockNumber < start_block` falls inside committed data (or is
        # ambiguous across exchanges during a partial-exchange backfill) and MUST NOT be truncated.
        with open(path, "rb") as fh:
            fh.seek(end_off)
            tail_raw = fh.read()
        tail_lines = tail_raw.splitlines(keepends=True)
        n_tail = len(tail_lines)
        for tidx, raw_tln in enumerate(tail_lines):
            is_last_unterminated = (tidx == n_tail - 1) and (not raw_tln.endswith(b"\n"))
            txt_tln = raw_tln.rstrip(b"\r\n").decode("utf-8", errors="replace").strip()
            if not txt_tln:
                if is_last_unterminated:
                    continue
                raise RuntimeError(
                    f"Ambiguous/malformed empty line in uncommitted tail of {path} past byte {end_off}"
                )
            trow = next(csv.reader([txt_tln]), [])
            if len(trow) != len(hdr_cols):
                if is_last_unterminated:
                    continue
                raise RuntimeError(
                    f"Ambiguous/malformed row in tail of {path} past byte {end_off}: "
                    f"expected {len(hdr_cols)} columns, got {len(trow)}"
                )
            try:
                tbn = int(trow[blk_idx])
            except Exception as exc:
                if is_last_unterminated:
                    continue
                raise RuntimeError(
                    f"Malformed non-integer blockNumber in tail of {path} past byte {end_off}"
                ) from exc
            if tbn < int(start_block):
                raise RuntimeError(
                    f"Malformed cursor csv_bytes ({end_off}) falls inside committed data in {path}: "
                    f"following row has blockNumber={tbn} < start_block={start_block}; "
                    "refusing to truncate committed or cross-exchange fills"
                )
    return hdr_cols


def _load_cursor():
    """Return (last_block, csv_bytes). csv_bytes is the orderFilled.csv size
    after the last committed batch, used to truncate any rows from an
    interrupted batch on resume. None for legacy/missing state."""
    state = _load_cursor_state()
    return state["last_block"], state["csv_bytes"]


def _save_cursor(
    next_block: int,
    csv_bytes: int,
    *,
    exchanges: Optional[Sequence[str]] = None,
    backfill: Optional[dict] = None,
) -> None:
    """Persist the cursor atomically (write-temp + os.replace) so an interrupt
    mid-write can't corrupt it into a genesis re-backfill."""
    payload: dict = {
        "last_block": next_block,
        "csv_bytes": csv_bytes,
        "exchanges": _normalize_exchanges(exchanges or EXCHANGE_CONTRACTS),
    }
    if backfill is not None:
        payload["backfill"] = backfill
    tmp = CURSOR_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(payload, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, CURSOR_FILE)


def _now() -> str:
    """Wall-clock timestamp prefix for progress logs (HH:MM:SS)."""
    return datetime.now().strftime("%H:%M:%S")


def _fmt_ts(unix_ts: int) -> str:
    """Format an on-chain block unix timestamp as a UTC datetime."""
    return datetime.fromtimestamp(unix_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _as_int(v):
    if isinstance(v, int):
        return v
    if isinstance(v, str):
        return int(v, 16) if v.startswith("0x") else int(v)
    raise TypeError(f"unexpected numeric value: {v!r}")


def _hex_to_bytes(s: str) -> bytes:
    return bytes.fromhex(s[2:] if s.startswith("0x") else s)


def _decode_log(log, ts_by_block: dict) -> list:
    """Decode one HyperSync Log into a v1-shaped CSV row."""
    # topics: [event_sig, orderHash, maker, taker]
    topics = log.topics
    maker = "0x" + topics[2][-40:].lower()
    taker = "0x" + topics[3][-40:].lower()

    data_bytes = _hex_to_bytes(log.data)
    side, token_id, maker_amt, taker_amt, _fee, _builder, _metadata = abi_decode(
        _DATA_TYPES, data_bytes
    )

    # V2 `side` reflects the MAKER order's side. BUY=0, SELL=1.
    # process_live treats "0" as USDC and any other id as an outcome token.
    if side == 0:
        maker_asset_id = "0"
        taker_asset_id = str(token_id)
    else:
        maker_asset_id = str(token_id)
        taker_asset_id = "0"

    bn = _as_int(log.block_number)
    raw_li = getattr(log, "log_index", None)
    li = _as_int(raw_li) if raw_li is not None else ""
    tx_hash = log.transaction_hash
    if not tx_hash.startswith("0x"):
        tx_hash = "0x" + tx_hash

    return [
        ts_by_block[bn],
        maker,
        maker_asset_id,
        str(maker_amt),
        taker,
        taker_asset_id,
        str(taker_amt),
        tx_hash,
        bn,
        li,
    ]


def _build_query(
    from_block: int,
    to_block: int,
    addresses: Sequence[str] = EXCHANGE_CONTRACTS,
) -> Query:
    return Query(
        from_block=from_block,
        to_block=to_block + 1,  # HyperSync to_block is exclusive
        logs=[
            LogSelection(
                address=list(addresses),
                topics=[[ORDERFILLED_TOPIC]],
            )
        ],
        field_selection=FieldSelection(
            block=[BlockField.NUMBER, BlockField.TIMESTAMP],
            log=[
                LogField.BLOCK_NUMBER,
                LogField.LOG_INDEX,
                LogField.TRANSACTION_HASH,
                LogField.TOPIC0,
                LogField.TOPIC1,
                LogField.TOPIC2,
                LogField.TOPIC3,
                LogField.DATA,
            ],
        ),
    )


def _pending_backfill_plan(state: dict) -> Optional[dict]:
    """Return a resumable backfill plan for newly added exchanges (e.g. Neg Risk V2
    and Exchange V3) when upgrading from an older single-contract cursor_state.json.

    Preserves the original `to_block` boundary across restarts and handles the crash
    window right after the final batch checkpoint (`next_block > to_block`) without
    restarting catch-up at genesis."""
    start_block = state["last_block"]
    if start_block <= V2_GENESIS_BLOCK:
        return None
    covered = set(_normalize_exchanges(state.get("exchanges")))
    missing = [a for a in EXCHANGE_CONTRACTS if a not in covered]
    if not missing:
        if state.get("backfill") is not None:
            raise RuntimeError(
                f"Malformed cursor backfill in {CURSOR_FILE}: backfill present while all exchanges are already covered"
            )
        return None
    expected_to = start_block - 1
    bf = state.get("backfill")
    if bf is not None:
        if not isinstance(bf, dict):
            raise RuntimeError(f"Malformed cursor backfill in {CURSOR_FILE}: expected object")
        bf_addrs = _normalize_exchanges(bf.get("addresses"))
        if set(bf_addrs) != set(missing):
            raise RuntimeError(
                f"Malformed cursor backfill.addresses ({bf_addrs!r}) does not match missing exchanges "
                f"({missing!r}); refusing to restart catch-up from genesis and duplicate fills"
            )
        next_b = bf.get("next_block")
        to_b = bf.get("to_block")
        if not _is_strict_int(next_b) or next_b < V2_GENESIS_BLOCK:
            raise RuntimeError(
                f"Malformed cursor backfill bounds (next_block={next_b}, to_block={to_b}, last_block={start_block})"
            )
        if (
            not _is_strict_int(to_b)
            or to_b < V2_GENESIS_BLOCK
            or to_b > expected_to
            or next_b > start_block
            or next_b > to_b + 1
        ):
            raise RuntimeError(
                f"Malformed cursor backfill bounds (next_block={next_b}, to_block={to_b}, last_block={start_block})"
            )
        # Recover original boundary from last_block - 1 whenever an older lagging
        # checkpoint (e.g. 6ecf24e) persisted a clamped to_block < last_block - 1.
        return {"addresses": missing, "from_block": next_b, "to_block": expected_to}
    return {
        "addresses": missing,
        "from_block": V2_GENESIS_BLOCK,
        "to_block": expected_to,
    }


async def _stream_range(
    client,
    writer,
    out,
    *,
    from_block: int,
    to_block: int,
    addresses: Sequence[str],
    on_commit,
    label: str = "",
    write_extra_cols: bool = True,
) -> tuple[int, Optional[int], Optional[int], int]:
    query = _build_query(from_block, to_block, addresses=addresses)
    receiver = await client.stream(query, StreamConfig())

    total = 0
    first_ts = last_ts = None
    last_next_block = from_block
    prune_floor = from_block
    seen_log_rows: dict[tuple[int, int], list] = {}
    prefix = f"{label} " if label else ""
    while True:
        res = await receiver.recv()
        if res is None:
            break

        blocks = res.data.blocks or []
        logs = res.data.logs or []
        raw_next_block = int(res.next_block)
        clamped_next_block = min(raw_next_block, to_block + 1)

        ts_by_block = {_as_int(b.number): _as_int(b.timestamp) for b in blocks}

        emitted_in_batch = 0
        if logs:
            batch_seen: dict[tuple[int, int], list] = {}
            decoded_unique: list[list] = []
            batch_max_bn: Optional[int] = None
            for log in logs:
                full_row = _decode_log(log, ts_by_block)
                bn_l, li_l = int(full_row[8]), int(full_row[9])
                if bn_l < from_block or bn_l > to_block:
                    raise RuntimeError(
                        f"Provider returned out-of-range fill ({bn_l}, {li_l}) outside requested [{from_block}, {to_block}]"
                    )
                if bn_l < prune_floor:
                    raise RuntimeError(
                        f"Provider replayed fill ({bn_l}, {li_l}) below retained overlap floor "
                        f"{prune_floor} (last_next_block={last_next_block}); refusing to duplicate fills"
                    )
                if batch_max_bn is None or bn_l > batch_max_bn:
                    batch_max_bn = bn_l
                dk = (bn_l, li_l)
                prev_row = batch_seen.get(dk)
                if prev_row is None:
                    prev_row = seen_log_rows.get(dk)
                if prev_row is not None:
                    if prev_row != full_row:
                        raise RuntimeError(f"Conflicting duplicate provider fill for ({bn_l}, {li_l})")
                    continue
                batch_seen[dk] = full_row
                decoded_unique.append(full_row)
            if batch_max_bn is not None and raw_next_block <= batch_max_bn:
                raise RuntimeError(
                    f"Provider returned non-advancing next_block={raw_next_block} <= max fill "
                    f"blockNumber={batch_max_bn}; refusing to commit inconsistent batch"
                )
            if decoded_unique:
                # Write in deterministic ascending (blockNumber, logIndex) order so the final row
                # always reflects the highest committed block in the batch.
                decoded_unique.sort(key=lambda r: (int(r[8]), int(r[9])))
                rows_to_write = decoded_unique if write_extra_cols else [r[:8] for r in decoded_unique]
                writer.writerows(rows_to_write)
                out.flush()
                os.fsync(out.fileno())
                emitted_in_batch = len(decoded_unique)
                total += emitted_in_batch
                seen_log_rows.update(batch_seen)

        # Never advance past requested to_block + 1 and never move backward on overlapping batches
        last_next_block = max(last_next_block, clamped_next_block)
        # Prune dedup map to a bounded sliding block window BEFORE committing so memory stays O(1).
        prune_floor = max(from_block, last_next_block - _OVERLAP_DEDUP_BLOCKS)
        if seen_log_rows:
            seen_log_rows = {k: v for k, v in seen_log_rows.items() if k[0] >= prune_floor}
        committed_bytes = os.fstat(out.fileno()).st_size
        on_commit(last_next_block, committed_bytes)

        if ts_by_block:
            if first_ts is None:
                first_ts = min(ts_by_block.values())
            last_ts = max(ts_by_block.values())
            reached = _fmt_ts(last_ts)
        else:
            reached = "       —             "
        print(
            f"[{_now()}]   {prefix}reached {reached} UTC  block {last_next_block - 1:>10,}  "
            f"events: {emitted_in_batch:>5}  total: {total:,}"
        )
    return total, first_ts, last_ts, last_next_block


async def _run() -> None:
    if not os.path.isdir(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR)

    url = os.environ.get("POLYGON_HYPERSYNC_URL", DEFAULT_URL)
    token = os.environ.get("HYPERSYNC_API") or None
    if not token:
        raise RuntimeError(
            "HYPERSYNC_API is not set. HyperSync requires a bearer token "
            "(mandatory since 2025-11-03). Generate a free one with HyperSync "
            "product access at https://envio.dev/app/api-tokens and add it to "
            ".env as HYPERSYNC_API."
        )
    # Validate cursor & local CSV state BEFORE contacting HyperSync so malformed cursors fail offline!
    state = _load_cursor_state()
    start_block = state["last_block"]
    committed_bytes = state["csv_bytes"]
    covered = list(state["exchanges"])
    backfill_plan = _pending_backfill_plan(state)
    has_cursor = bool(state.get("has_cursor"))
    try:
        cur_sz = os.path.getsize(OUTPUT_FILE)
        has_csv = True
    except FileNotFoundError:
        cur_sz = 0
        has_csv = False
    except OSError as exc:
        raise RuntimeError(f"Unreadable output CSV {OUTPUT_FILE}: {exc}") from exc
    if state.get("below_genesis_cursor") and has_csv and cur_sz > 0:
        raise RuntimeError(
            f"Malformed cursor file {CURSOR_FILE}: last_block is below V2_GENESIS_BLOCK while "
            f"{OUTPUT_FILE} already contains data; refusing to restart from genesis and duplicate fills"
        )
    if has_cursor and not state.get("below_genesis_cursor"):
        if not has_csv or cur_sz == 0:
            raise RuntimeError(
                f"{OUTPUT_FILE} is missing or empty while {CURSOR_FILE} has committed checkpoint "
                f"(last_block={start_block}, csv_bytes={committed_bytes}); refusing to skip prior fills"
            )
    if has_csv and cur_sz > 0:
        if committed_bytes is not None:
            if cur_sz < committed_bytes:
                raise RuntimeError(
                    f"{OUTPUT_FILE} ({cur_sz:,} bytes) is shorter than committed cursor "
                    f"({committed_bytes:,} bytes); refusing to append over truncated output"
                )
            _validate_csv_boundary(
                OUTPUT_FILE,
                committed_bytes,
                start_block=start_block,
                backfill_plan=backfill_plan,
            )
            # Reconcile any uncommitted interrupted tail IMMEDIATELY after boundary validation (BEFORE
            # returning early on a lagging provider) so downstream `process_live()` never consumes
            # uncommitted rows when `update_chain()` exits early.
            if cur_sz > committed_bytes:
                os.truncate(OUTPUT_FILE, committed_bytes)
                print(f"[{_now()}] Discarded {cur_sz - committed_bytes:,} bytes from an interrupted batch")
                cur_sz = committed_bytes
        elif has_cursor:
            # Legacy cursor without csv_bytes: verify exact schema, complete final row, and no uncommitted tail!
            _validate_csv_boundary(
                OUTPUT_FILE,
                cur_sz,
                start_block=start_block,
                backfill_plan=backfill_plan,
                legacy_no_offset=True,
            )
        else:
            raise RuntimeError(
                f"{OUTPUT_FILE} already exists ({cur_sz:,} bytes) without {CURSOR_FILE}; "
                "refusing to restart from genesis and duplicate fills"
            )

    client = hypersync.HypersyncClient(ClientConfig(url=url, bearer_token=token))

    print(f"[{_now()}] HyperSync: {url} (with token)")
    print(f"[{_now()}] Tracking {len(EXCHANGE_CONTRACTS)} exchanges: CTF V2, Neg Risk V2, Exchange V3")

    height = await client.get_height()
    safe_height = height - CONFIRMATIONS

    print(f"[{_now()}] Archive height: {height:,}  (safe: {safe_height:,} after {CONFIRMATIONS} confs)")
    print(f"[{_now()}] Resuming from block {start_block:,}")

    if start_block > safe_height and backfill_plan is None:
        print(f"[{_now()}] Already up to date.")
        return

    new_file = (not os.path.isfile(OUTPUT_FILE)) or (os.path.getsize(OUTPUT_FILE) == 0)
    write_extra_cols = True
    if new_file:
        if os.path.isfile(CURSOR_FILE) and not state.get("below_genesis_cursor"):
            raise RuntimeError(
                f"{OUTPUT_FILE} is missing or empty while {CURSOR_FILE} has committed checkpoint "
                f"(last_block={start_block}, csv_bytes={committed_bytes}); refusing to skip prior fills"
            )
        with open(OUTPUT_FILE, "w", newline="") as f:
            csv.writer(f).writerow(COLUMNS)
            f.flush()
            os.fsync(f.fileno())
            header_bytes = os.fstat(f.fileno()).st_size
        # Checkpoint header byte length BEFORE streaming batch 1 so an interrupt between
        # first write and first cursor commit truncates the uncommitted batch cleanly.
        _save_cursor(start_block, header_bytes, exchanges=covered, backfill=state.get("backfill"))
        committed_bytes = header_bytes
    else:
        size = os.path.getsize(OUTPUT_FILE)
        if committed_bytes is not None:
            # Drop any rows written past the last committed batch (interrupted run),
            # so resuming from start_block can't duplicate them. Reject short or misaligned CSVs.
            if size < committed_bytes:
                raise RuntimeError(
                    f"{OUTPUT_FILE} ({size:,} bytes) is shorter than committed cursor "
                    f"({committed_bytes:,} bytes); refusing to append over truncated output"
                )
            hdr = _validate_csv_boundary(
                OUTPUT_FILE,
                committed_bytes,
                start_block=start_block,
                backfill_plan=backfill_plan,
            )
            if size > committed_bytes:
                os.truncate(OUTPUT_FILE, committed_bytes)
                print(f"[{_now()}] Discarded {size - committed_bytes:,} bytes from an interrupted batch")
        elif os.path.isfile(CURSOR_FILE):
            # Migrate legacy cursor without csv_bytes ONLY after verifying exact schema & committed boundary!
            hdr = _validate_csv_boundary(
                OUTPUT_FILE,
                size,
                start_block=start_block,
                backfill_plan=backfill_plan,
                legacy_no_offset=True,
            )
            _save_cursor(start_block, size, exchanges=covered, backfill=state.get("backfill"))
            committed_bytes = size
        else:
            raise RuntimeError(
                f"{OUTPUT_FILE} already exists ({size:,} bytes) without {CURSOR_FILE}; "
                "refusing to restart from genesis and duplicate fills"
            )
        # Preserve legacy 8-column header alignment when appending to an existing pre-v2 CSV
        write_extra_cols = ("blockNumber" in hdr and "logIndex" in hdr)

    total = 0
    first_ts = last_ts = None
    out = open(OUTPUT_FILE, "a", newline="")
    writer = csv.writer(out)
    try:
        # If upgrading from a single-contract cursor (CTF V2 only), catch up
        # Neg Risk V2 & Exchange V3 up to the original target boundary without duplicating CTF V2.
        backfill_complete = backfill_plan is None
        if backfill_plan is not None:
            bf_addrs = backfill_plan["addresses"]
            bf_from = backfill_plan["from_block"]
            target_to = backfill_plan["to_block"]
            bf_to = min(target_to, safe_height)
            delivered_next = bf_from
            if bf_from <= bf_to:
                print(
                    f"[{_now()}] Catching up {len(bf_addrs)} newly added exchange(s) "
                    f"from block {bf_from:,} → {bf_to:,} (target boundary {target_to:,})"
                )
                bf_total, bf_first, bf_last, delivered_next = await _stream_range(
                    client,
                    writer,
                    out,
                    from_block=bf_from,
                    to_block=bf_to,
                    addresses=bf_addrs,
                    label="[catchup]",
                    write_extra_cols=write_extra_cols,
                    on_commit=lambda nb, cb: _save_cursor(
                        start_block,
                        cb,
                        exchanges=covered,
                        backfill={"addresses": bf_addrs, "next_block": nb, "to_block": target_to},
                    ),
                )
                total += bf_total
                if bf_first is not None:
                    first_ts = bf_first if first_ts is None else min(first_ts, bf_first)
                if bf_last is not None:
                    last_ts = bf_last if last_ts is None else max(last_ts, bf_last)
            # Only clear backfill & mark all exchanges covered once the FULL original target boundary
            # has actually been delivered by the provider (never when safe_height < target_to or stream stops early).
            if delivered_next > target_to:
                covered = list(EXCHANGE_CONTRACTS)
                backfill_complete = True
                _save_cursor(
                    start_block,
                    os.fstat(out.fileno()).st_size,
                    exchanges=covered,
                    backfill=None,
                )
            else:
                _save_cursor(
                    start_block,
                    os.fstat(out.fileno()).st_size,
                    exchanges=covered,
                    backfill={"addresses": bf_addrs, "next_block": delivered_next, "to_block": target_to},
                )

        if backfill_complete and start_block <= safe_height:
            main_total, main_first, main_last, _ = await _stream_range(
                client,
                writer,
                out,
                from_block=start_block,
                to_block=safe_height,
                addresses=EXCHANGE_CONTRACTS,
                write_extra_cols=write_extra_cols,
                on_commit=lambda nb, cb: _save_cursor(
                    nb,
                    cb,
                    exchanges=EXCHANGE_CONTRACTS,
                ),
            )
            total += main_total
            if main_first is not None:
                first_ts = main_first if first_ts is None else min(first_ts, main_first)
            if main_last is not None:
                last_ts = main_last if last_ts is None else max(last_ts, main_last)
    finally:
        out.close()

    if first_ts is not None:
        print(
            f"[{_now()}] Done. Wrote {total:,} new rows spanning "
            f"{_fmt_ts(first_ts)} → {_fmt_ts(last_ts)} UTC."
        )
    else:
        print(f"[{_now()}] Done. Wrote {total:,} new rows to {OUTPUT_FILE}.")


def update_chain() -> None:
    """Sync entrypoint so the pipeline can call it directly."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)  # live progress when piped
    asyncio.run(_run())


if __name__ == "__main__":
    update_chain()
