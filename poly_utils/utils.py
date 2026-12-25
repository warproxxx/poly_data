"""Helpers for loading markets and backfilling tokens that aren't in markets.csv."""

import csv
import json
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Iterable

import polars as pl
import requests

GAMMA_MARKETS = "https://gamma-api.polymarket.com/markets"

# Token IDs per Gamma request. The URL holds ~50 of these 77-char ids before the
# server returns 414 (URI too large), so 40 leaves headroom.
_MISSING_BATCH = 40
_MISSING_WORKERS = 12

_local = threading.local()


def _gamma_session() -> requests.Session:
    s = getattr(_local, "s", None)
    if s is None:
        s = requests.Session()
        _local.s = s
    return s


MARKETS_CSV = "data/markets.csv"
MISSING_MARKETS_CSV = "data/missing_markets.csv"


def _token_exprs(col: str = "clobTokenIds", prefix: str = "token") -> list:
    """Vectorized token1/token2 expressions from a JSON-array string column
    (e.g. `clobTokenIds` or `positionIds` like `'["123", "456"]'`).

    Strips brackets/quotes/whitespace and splits on comma — fully vectorized
    (~100× faster than a per-row Python UDF over 1.5M+ markets) and tolerant of
    empty or malformed values, which yield nulls rather than raising.
    """
    parts = pl.col(col).str.replace_all(r'[\[\]"\s]', "").str.split(",")

    def _nth(i: int):
        v = parts.list.get(i, null_on_oob=True)
        return pl.when(v.str.len_chars() > 0).then(v).otherwise(None)

    return [_nth(0).alias(f"{prefix}1"), _nth(1).alias(f"{prefix}2")]


def _csv_columns(path: str) -> list[str]:
    with open(path, newline="", encoding="utf-8") as f:
        return next(csv.reader(f), [])


def _coalesce_market_frames(frames: list[pl.DataFrame], *, lean: bool) -> pl.DataFrame:
    """Combine `markets.csv` and `missing_markets.csv` without dropping V3 `positionIds`
    when a market already exists in `markets.csv` under its legacy `clobTokenIds`."""
    df = pl.concat(frames, how="diagonal_relaxed")
    if "positionIds" in df.columns:
        df = df.with_columns(
            pl.when(pl.col("positionIds").str.len_chars() > 0)
            .then(pl.col("positionIds"))
            .otherwise(None)
            .alias("positionIds")
        )
    if "clobTokenIds" in df.columns:
        df = df.with_columns(
            pl.when(pl.col("clobTokenIds").str.len_chars() > 0)
            .then(pl.col("clobTokenIds"))
            .otherwise(None)
            .alias("clobTokenIds")
        )
    if lean:
        aggs = [pl.col("clobTokenIds").drop_nulls().first().alias("clobTokenIds")]
        if "positionIds" in df.columns:
            aggs.append(pl.col("positionIds").drop_nulls().first().alias("positionIds"))
        return df.group_by("id", maintain_order=True).agg(aggs)

    base = df.unique(subset=["id"], keep="first")
    if "positionIds" in df.columns:
        pos_map = (
            df.filter(pl.col("positionIds").is_not_null())
            .unique(subset=["id"], keep="first")
            .select(["id", pl.col("positionIds").alias("_merged_positionIds")])
        )
        base = (
            base.join(pos_map, on="id", how="left")
            .with_columns(
                pl.coalesce([pl.col("positionIds"), pl.col("_merged_positionIds")]).alias("positionIds")
            )
            .drop("_merged_positionIds")
        )
    return base


def get_lean_markets() -> pl.DataFrame:
    """
    Same as `get_markets()` but loads only the identifier and token columns
    (`id`, `token1`, `token2`, plus `pos_token1`, `pos_token2` when V3
    `positionIds` are present). Drops the wide schema to keep memory bounded
    during chunked processing — typically ~10× smaller than get_markets().
    """
    frames = []
    for fname in (MARKETS_CSV, MISSING_MARKETS_CSV):
        if os.path.exists(fname):
            hdr = set(_csv_columns(fname))
            cols = [c for c in ("id", "clobTokenIds", "positionIds") if c in hdr]
            if not cols:
                continue
            df = pl.read_csv(
                fname,
                columns=cols,
                schema_overrides={c: pl.Utf8 for c in cols},
                ignore_errors=True,
            )
            frames.append(df)
    if not frames:
        raise FileNotFoundError(
            "markets.csv not found — run update_markets() first"
        )
    df = _coalesce_market_frames(frames, lean=True)
    exprs = _token_exprs("clobTokenIds", "token")
    drop_cols = ["clobTokenIds"]
    if "positionIds" in df.columns:
        exprs += _token_exprs("positionIds", "pos_token")
        drop_cols.append("positionIds")
    return df.with_columns(exprs).drop(drop_cols)


def get_markets() -> pl.DataFrame:
    """
    Load markets.csv (+ missing_markets.csv if present) and derive token1/token2
    (and pos_token1/pos_token2 when V3 positionIds are present).
    """
    frames = []
    for fname in (MARKETS_CSV, MISSING_MARKETS_CSV):
        if os.path.exists(fname):
            hdr = set(_csv_columns(fname))
            overrides = {"id": pl.Utf8, "clobTokenIds": pl.Utf8}
            if "positionIds" in hdr:
                overrides["positionIds"] = pl.Utf8
            # Force id/token columns to string so concat across files stays consistent.
            df = pl.read_csv(
                fname,
                infer_schema_length=10_000,
                schema_overrides=overrides,
                ignore_errors=True,
            )
            frames.append(df)

    if not frames:
        raise FileNotFoundError(
            "markets.csv not found — run update_markets() first"
        )

    df = _coalesce_market_frames(frames, lean=False)

    if "clobTokenIds" not in df.columns:
        raise KeyError(
            "markets.csv is missing the 'clobTokenIds' column — re-run update_markets()"
        )

    exprs = _token_exprs("clobTokenIds", "token")
    if "positionIds" in df.columns:
        exprs += _token_exprs("positionIds", "pos_token")
    return df.with_columns(exprs)


def _flatten_value(v):
    if v is None:
        return ""
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return v


def _market_cond_id(m: dict) -> str:
    """Stable id for a Gamma market — conditionId, to match the CLOB-built
    markets.csv (whose `id` column is the on-chain condition_id)."""
    return str(m.get("conditionId") or m.get("id") or "")


def _parse_id_list(raw) -> list[str]:
    if isinstance(raw, list):
        return [str(x).strip() for x in raw if x is not None and str(x).strip()]
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                return [str(x).strip() for x in parsed if x is not None and str(x).strip()]
        except Exception:
            pass
    return []


def _market_token_set(m: dict) -> set[str]:
    return set(_parse_id_list(m.get("clobTokenIds"))) | set(_parse_id_list(m.get("positionIds")))


def _fetch_token_batch(token_ids: list) -> list:
    """Fetch markets for a batch of token/position IDs from Gamma.

    Queries BOTH `position_ids` (Protocol V2 / Exchange V3) and `clob_token_ids`
    (legacy CTF V1/V2), across `closed=true` and `closed=false`. Many legacy
    markets migrated to Exchange V3 carry distinct `positionIds` that Gamma's
    `clob_token_ids` filter does not match.
    """
    s = _gamma_session()
    found: dict = {}
    matched_tokens: set[str] = set()
    requested = [str(t) for t in token_ids if t and str(t) != "0"]
    for param_name, closed_flag in (
        ("position_ids", "true"),
        ("position_ids", "false"),
        ("clob_token_ids", "true"),
        ("clob_token_ids", "false"),
    ):
        remaining = [t for t in requested if t not in matched_tokens]
        if not remaining:
            break
        params = [(param_name, t) for t in remaining]
        params += [("closed", closed_flag), ("limit", max(len(remaining), 60))]
        try:
            resp = s.get(GAMMA_MARKETS, params=params, timeout=20)
            if resp.status_code != 200:
                continue
            payload = resp.json()
            markets = (
                payload
                if isinstance(payload, list)
                else payload.get("markets") or payload.get("data") or []
            )
            for m in markets:
                cid = _market_cond_id(m)
                if not cid:
                    continue
                toks = _market_token_set(m)
                if not (toks & set(remaining)):
                    continue
                found[cid] = m
                matched_tokens.update(toks)
        except Exception as e:
            print(f"  ! batch fetch failed ({param_name}, closed={closed_flag}, {len(remaining)} tokens): {e}")
    return list(found.values())


# Columns written to missing_markets.csv. `id` = conditionId so the join key and
# market_id stay consistent with the CLOB-built markets.csv; both `clobTokenIds`
# and `positionIds` are persisted so legacy V1/V2 and Exchange V3 trades all join.
_MISSING_COLUMNS = [
    "id",
    "clobTokenIds",
    "positionIds",
    "conditionId",
    "question",
    "slug",
    "closed",
]


def _upgrade_missing_csv_header(path: str) -> None:
    """If an existing missing_markets.csv predates the `positionIds` column,
    upgrade it atomically in place so appended rows align cleanly."""
    if not os.path.exists(path):
        return
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    if not rows or "positionIds" in rows[0]:
        return
    old_hdr = rows[0]
    tmp = path + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(_MISSING_COLUMNS)
        for row in rows[1:]:
            rec = {old_hdr[i]: row[i] for i in range(min(len(old_hdr), len(row)))}
            writer.writerow([rec.get(c, "") for c in _MISSING_COLUMNS])
    os.replace(tmp, path)


def update_missing_tokens(missing_ids: Iterable[str]) -> None:
    """
    Fetch markets for asset IDs that appear in trades but aren't in markets.csv.

    Batches token ids (~40 per Gamma request) and runs the batches in parallel,
    rather than one request per token, so the run-time fallback is fast. Results
    are appended to missing_markets.csv with `id` = conditionId, matching the
    CLOB-built markets.csv schema and preserving V3 `positionIds`.
    """
    missing_ids = [m for m in missing_ids if m and m != "0"]
    if not missing_ids:
        return

    out = MISSING_MARKETS_CSV
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    _upgrade_missing_csv_header(out)

    existing_tokens_by_id: dict[str, set[str]] = {}
    if os.path.exists(out):
        with open(out, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                cid = row.get("id") or ""
                if cid:
                    existing_tokens_by_id.setdefault(cid, set()).update(
                        _parse_id_list(row.get("clobTokenIds"))
                        + _parse_id_list(row.get("positionIds"))
                    )

    batches = [
        missing_ids[i : i + _MISSING_BATCH]
        for i in range(0, len(missing_ids), _MISSING_BATCH)
    ]

    fetched: list = []
    with ThreadPoolExecutor(max_workers=_MISSING_WORKERS) as ex:
        for markets in ex.map(_fetch_token_batch, batches):
            for m in markets:
                cid = _market_cond_id(m)
                if not cid:
                    continue
                new_toks = _market_token_set(m)
                known_toks = existing_tokens_by_id.get(cid)
                # Write if market is new OR adds previously unrecorded V3 positionIds.
                if known_toks is None or bool(new_toks - known_toks):
                    existing_tokens_by_id.setdefault(cid, set()).update(new_toks)
                    fetched.append(m)

    if not fetched:
        print("  (no markets found for missing tokens)")
        return

    write_header = not os.path.exists(out)
    with open(out, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if write_header:
            writer.writerow(_MISSING_COLUMNS)
        for m in fetched:
            cid = _market_cond_id(m)
            ct_val = _flatten_value(m.get("clobTokenIds"))
            pos_val = _flatten_value(m.get("positionIds"))
            writer.writerow(
                [
                    cid,
                    ct_val or pos_val,
                    pos_val,
                    cid,
                    _flatten_value(m.get("question")),
                    _flatten_value(m.get("slug")),
                    _flatten_value(m.get("closed")),
                ]
            )

    print(f"  Fetched {len(fetched)} missing markets → {out}")
