"""Tier-1 unit tests for process_live._processed_df — the core labeling logic.

A regression here (price inversion, direction flip, wrong join) would corrupt
every trade, so we feed tiny inline orders + markets frames and assert the
exact derived price, direction, USD/token amounts, and that unknown markets
stay null instead of leaking a label.
"""

import polars as pl
import pytest

from update_utils.process_live import _processed_df, _read_last_line


class TestReadLastLine:
    def test_multiple_lines(self, tmp_path):
        p = tmp_path / "f.csv"
        p.write_text("a,1\nb,2\nc,3\n")
        assert _read_last_line(str(p)) == "c,3"

    def test_no_trailing_newline(self, tmp_path):
        p = tmp_path / "f.csv"
        p.write_text("a,1\nb,2")
        assert _read_last_line(str(p)) == "b,2"

    def test_single_line(self, tmp_path):
        p = tmp_path / "f.csv"
        p.write_text("only,row\n")
        assert _read_last_line(str(p)) == "only,row"

    def test_empty_file(self, tmp_path):
        p = tmp_path / "f.csv"
        p.write_text("")
        assert _read_last_line(str(p)) == ""

    def test_line_longer_than_chunk(self, tmp_path):
        # last line exceeds the 4096-byte seek block -> must keep walking back
        p = tmp_path / "f.csv"
        last = "x" * 10000
        p.write_text("first\n" + last + "\n")
        assert _read_last_line(str(p)) == last

TOKEN = "1001"
OTHER = "1002"

ORDERS_SCHEMA = {
    "timestamp": pl.Int64,
    "maker": pl.Utf8,
    "makerAssetId": pl.Utf8,
    "makerAmountFilled": pl.Int64,
    "taker": pl.Utf8,
    "takerAssetId": pl.Utf8,
    "takerAmountFilled": pl.Int64,
    "transactionHash": pl.Utf8,
}


def _markets():
    return pl.DataFrame({"id": ["mktA"], "token1": [TOKEN], "token2": [OTHER]})


def _orders(**overrides):
    base = {
        "timestamp": 1, "maker": "0xm", "makerAssetId": "0", "makerAmountFilled": 1,
        "taker": "0xt", "takerAssetId": TOKEN, "takerAmountFilled": 1, "transactionHash": "0xtx",
    }
    base.update(overrides)
    return pl.DataFrame([base], schema=ORDERS_SCHEMA)


def test_maker_buys_token():
    # maker pays 3.4 USDC, receives 5.0 token -> price 0.68
    df = _orders(makerAssetId="0", makerAmountFilled=3_400_000,
                 takerAssetId=TOKEN, takerAmountFilled=5_000_000)
    out = _processed_df(df, _markets()).row(0, named=True)
    assert out["market_id"] == "mktA"
    assert out["maker_direction"] == "BUY"
    assert out["taker_direction"] == "SELL"
    assert out["usd_amount"] == pytest.approx(3.4)
    assert out["token_amount"] == pytest.approx(5.0)
    assert out["price"] == pytest.approx(0.68)
    assert out["nonusdc_side"] == "token1"


def test_maker_sells_token():
    # maker gives 5.0 token, receives 3.4 USDC -> price 0.68, directions flipped
    df = _orders(makerAssetId=TOKEN, makerAmountFilled=5_000_000,
                 takerAssetId="0", takerAmountFilled=3_400_000)
    out = _processed_df(df, _markets()).row(0, named=True)
    assert out["market_id"] == "mktA"
    assert out["maker_direction"] == "SELL"
    assert out["taker_direction"] == "BUY"
    assert out["usd_amount"] == pytest.approx(3.4)
    assert out["token_amount"] == pytest.approx(5.0)
    assert out["price"] == pytest.approx(0.68)


def test_unknown_token_stays_null():
    df = _orders(makerAssetId="0", makerAmountFilled=1_000_000,
                 takerAssetId="9999", takerAmountFilled=2_000_000)
    out = _processed_df(df, _markets()).row(0, named=True)
    assert out["market_id"] is None
    assert out["nonusdc_side"] is None
    # price is pure arithmetic, still computed even when the market is unknown
    assert out["price"] == pytest.approx(0.5)


def test_output_columns():
    out = _processed_df(_orders(), _markets())
    assert out.columns == [
        "timestamp", "market_id", "maker", "taker", "nonusdc_side",
        "maker_direction", "taker_direction", "price", "usd_amount",
        "token_amount", "transactionHash",
    ]


def test_dual_id_v3_position_ids_join_without_duplication():
    """Migrated V1->V3 markets carry different clobTokenIds (token1/token2) and
    Protocol V2 positionIds (pos_token1/pos_token2); both must resolve to the
    same market_id and side, and identical IDs must never duplicate rows."""
    markets = pl.DataFrame(
        {
            "id": ["mktDual", "mktPureV3"],
            "token1": ["1001", "3001"],
            "token2": ["1002", "3002"],
            "pos_token1": ["2001", "3001"],
            "pos_token2": ["2002", "3002"],
        }
    )
    df = pl.concat(
        [
            _orders(makerAssetId="0", makerAmountFilled=4_000_000, takerAssetId="1001", takerAmountFilled=10_000_000),
            _orders(makerAssetId="0", makerAmountFilled=6_000_000, takerAssetId="2002", takerAmountFilled=10_000_000),
            _orders(makerAssetId="3001", makerAmountFilled=5_000_000, takerAssetId="0", takerAmountFilled=2_500_000),
        ]
    )
    out = _processed_df(df, markets)
    assert len(out) == 3
    rows = out.to_dicts()
    assert rows[0]["market_id"] == "mktDual" and rows[0]["nonusdc_side"] == "token1"
    assert rows[1]["market_id"] == "mktDual" and rows[1]["nonusdc_side"] == "token2"
    assert rows[2]["market_id"] == "mktPureV3" and rows[2]["nonusdc_side"] == "token1"


def test_resume_uses_block_and_log_index_without_replaying_repeated_tx_counterparty(tmp_path, monkeypatch):
    """Codex R1 P1: repeated `(timestamp, transactionHash, maker, taker)` fills in the same tx
    must resume cleanly by `(blockNumber, logIndex)` with zero replayed fills."""
    import update_utils.process_live as plive

    orders_csv = tmp_path / "orderFilled.csv"
    trades_csv = tmp_path / "trades.csv"
    cursor_json = tmp_path / "process_cursor.json"
    orders_csv.write_text(
        "timestamp,maker,makerAssetId,makerAmountFilled,taker,takerAssetId,takerAmountFilled,transactionHash,blockNumber,logIndex\n"
        "1780000000,0xm,0,1000000,0xt,1001,2000000,0xtx1,90000001,5\n"
        "1780000000,0xm,0,3000000,0xt,1001,6000000,0xtx1,90000001,9\n"
    )
    monkeypatch.setattr(plive, "ORDERS_CSV", str(orders_csv))
    monkeypatch.setattr(plive, "TRADES_CSV", str(trades_csv))
    monkeypatch.setattr(plive, "PROCESS_CURSOR_FILE", str(cursor_json))
    monkeypatch.setattr(plive, "CHUNK_SIZE", 0)
    monkeypatch.setattr(plive, "get_lean_markets", lambda: _markets())
    monkeypatch.setattr(plive, "_discover_missing_tokens", lambda df: None)

    plive.process_live()
    assert len(pl.read_csv(trades_csv)) == 2

    # Append one brand-new fill in the SAME tx with the SAME maker/taker at logIndex=12
    with open(orders_csv, "a") as f:
        f.write("1780000000,0xm,0,5000000,0xt,1001,10000000,0xtx1,90000001,12\n")

    plive.process_live()
    out = pl.read_csv(trades_csv)
    assert len(out) == 3  # zero replayed fills!
    assert out["usd_amount"].to_list() == pytest.approx([1.0, 3.0, 5.0])


def test_interrupt_after_append_before_cursor_rename_truncates_uncommitted_tail(tmp_path, monkeypatch):
    """Codex R2 P1: interrupting after appending fill 5 to trades.csv and before
    atomically renaming process_cursor.json must truncate the uncommitted tail on
    restart so three fills yield exact [1, 3, 5] instead of [1, 3, 5, 5]."""
    import update_utils.process_live as plive

    orders_csv = tmp_path / "orderFilled.csv"
    trades_csv = tmp_path / "trades.csv"
    cursor_json = tmp_path / "process_cursor.json"
    orders_csv.write_text(
        "timestamp,maker,makerAssetId,makerAmountFilled,taker,takerAssetId,takerAmountFilled,transactionHash,blockNumber,logIndex\n"
        "1780000000,0xm,0,1000000,0xt,1001,2000000,0xtx1,90000001,5\n"
        "1780000001,0xm,0,3000000,0xt,1001,6000000,0xtx2,90000002,6\n"
    )
    monkeypatch.setattr(plive, "ORDERS_CSV", str(orders_csv))
    monkeypatch.setattr(plive, "TRADES_CSV", str(trades_csv))
    monkeypatch.setattr(plive, "PROCESS_CURSOR_FILE", str(cursor_json))
    monkeypatch.setattr(plive, "CHUNK_SIZE", 0)
    monkeypatch.setattr(plive, "get_lean_markets", lambda: _markets())
    monkeypatch.setattr(plive, "_discover_missing_tokens", lambda df: None)

    plive.process_live()
    assert pl.read_csv(trades_csv)["usd_amount"].to_list() == pytest.approx([1.0, 3.0])

    # Add fill 5, simulate crash right after _write_chunk append and BEFORE cursor rename
    with open(orders_csv, "a") as f:
        f.write("1780000002,0xm,0,5000000,0xt,1001,10000000,0xtx3,90000003,7\n")

    real_save = plive._save_process_cursor

    def crash_on_cursor_save(marker):
        raise RuntimeError("simulated power loss before cursor rename")

    monkeypatch.setattr(plive, "_save_process_cursor", crash_on_cursor_save)
    with pytest.raises(RuntimeError, match="simulated power loss"):
        plive.process_live()

    # trades.csv has uncommitted fill 5 already appended on disk while cursor is still at fill 3
    assert len(pl.read_csv(trades_csv)) == 3

    # Restore cursor save and restart: must truncate uncommitted fill 5 then rewrite cleanly once
    monkeypatch.setattr(plive, "_save_process_cursor", real_save)
    plive.process_live()
    out = pl.read_csv(trades_csv)
    assert out["usd_amount"].to_list() == pytest.approx([1.0, 3.0, 5.0])


def test_interrupt_on_initial_write_before_first_cursor_commit_truncates_cleanly(tmp_path, monkeypatch):
    """Interrupting after the very first chunk write (before cursor advances from 0)
    must also truncate cleanly on restart with zero duplicated rows."""
    import update_utils.process_live as plive

    orders_csv = tmp_path / "orderFilled.csv"
    trades_csv = tmp_path / "trades.csv"
    cursor_json = tmp_path / "process_cursor.json"
    orders_csv.write_text(
        "timestamp,maker,makerAssetId,makerAmountFilled,taker,takerAssetId,takerAmountFilled,transactionHash,blockNumber,logIndex\n"
        "1780000000,0xm,0,1000000,0xt,1001,2000000,0xtx1,90000001,5\n"
        "1780000001,0xm,0,3000000,0xt,1001,6000000,0xtx2,90000002,6\n"
        "1780000002,0xm,0,5000000,0xt,1001,10000000,0xtx3,90000003,7\n"
    )
    monkeypatch.setattr(plive, "ORDERS_CSV", str(orders_csv))
    monkeypatch.setattr(plive, "TRADES_CSV", str(trades_csv))
    monkeypatch.setattr(plive, "PROCESS_CURSOR_FILE", str(cursor_json))
    monkeypatch.setattr(plive, "CHUNK_SIZE", 0)
    monkeypatch.setattr(plive, "get_lean_markets", lambda: _markets())
    monkeypatch.setattr(plive, "_discover_missing_tokens", lambda df: None)

    real_save = plive._save_process_cursor
    calls = {"n": 0}

    def crash_on_second_save(marker):
        calls["n"] += 1
        if calls["n"] == 1:
            return real_save(marker)  # initial 0-byte cursor
        raise RuntimeError("simulated crash after first chunk write")

    monkeypatch.setattr(plive, "_save_process_cursor", crash_on_second_save)
    with pytest.raises(RuntimeError, match="simulated crash"):
        plive.process_live()

    monkeypatch.setattr(plive, "_save_process_cursor", real_save)
    plive.process_live()
    out = pl.read_csv(trades_csv)
    assert out["usd_amount"].to_list() == pytest.approx([1.0, 3.0, 5.0])


def test_upgrade_from_3f50083_without_output_bytes_migrates_before_first_append(tmp_path, monkeypatch):
    """Codex R3 P1: interrupting the very first append after upgrading from a 3f50083
    process_cursor.json (lacking output_bytes) must migrate output_bytes first so
    restart truncates the uncommitted tail and yields exact [1, 3, 5] (never [1, 3, 5, 5])."""
    import json
    import update_utils.process_live as plive

    orders_csv = tmp_path / "orderFilled.csv"
    trades_csv = tmp_path / "trades.csv"
    cursor_json = tmp_path / "process_cursor.json"
    orders_csv.write_text(
        "timestamp,maker,makerAssetId,makerAmountFilled,taker,takerAssetId,takerAmountFilled,transactionHash,blockNumber,logIndex\n"
        "1780000000,0xm,0,1000000,0xt,1001,2000000,0xtx1,90000001,5\n"
        "1780000001,0xm,0,3000000,0xt,1001,6000000,0xtx2,90000002,6\n"
    )
    monkeypatch.setattr(plive, "ORDERS_CSV", str(orders_csv))
    monkeypatch.setattr(plive, "TRADES_CSV", str(trades_csv))
    monkeypatch.setattr(plive, "PROCESS_CURSOR_FILE", str(cursor_json))
    monkeypatch.setattr(plive, "CHUNK_SIZE", 0)
    monkeypatch.setattr(plive, "get_lean_markets", lambda: _markets())
    monkeypatch.setattr(plive, "_discover_missing_tokens", lambda df: None)

    plive.process_live()
    # Downgrade cursor to exact 3f50083 format (strip output_bytes)
    cur = json.loads(cursor_json.read_text())
    cur.pop("output_bytes", None)
    cursor_json.write_text(json.dumps(cur))

    # Append fill 5, then crash on the post-append cursor save (allowing the pre-append migration save!)
    with open(orders_csv, "a") as f:
        f.write("1780000002,0xm,0,5000000,0xt,1001,10000000,0xtx3,90000003,7\n")

    real_save = plive._save_process_cursor
    saves = {"n": 0}

    def allow_migration_crash_post_append(marker):
        saves["n"] += 1
        if saves["n"] == 1:
            return real_save(marker)  # pre-append byte migration
        raise RuntimeError("crash after first upgraded append before cursor rename")

    monkeypatch.setattr(plive, "_save_process_cursor", allow_migration_crash_post_append)
    with pytest.raises(RuntimeError, match="crash after first upgraded append"):
        plive.process_live()

    # Restart cleanly -> must yield exact [1, 3, 5] with zero duplication!
    monkeypatch.setattr(plive, "_save_process_cursor", real_save)
    plive.process_live()
    out = pl.read_csv(trades_csv)
    assert out["usd_amount"].to_list() == pytest.approx([1.0, 3.0, 5.0])


def test_rejects_boolean_output_bytes_and_empty_or_incomplete_cursor_without_truncating(tmp_path, monkeypatch):
    """Codex R4 P1: output_bytes=false must NOT be treated as 0 (which previously truncated [1,3,5] to [5]),
    and empty/malformed markers must raise RuntimeError before touching trades.csv."""
    import json
    import update_utils.process_live as plive

    orders_csv = tmp_path / "orderFilled.csv"
    trades_csv = tmp_path / "trades.csv"
    cursor_json = tmp_path / "process_cursor.json"
    orders_csv.write_text(
        "timestamp,maker,makerAssetId,makerAmountFilled,taker,takerAssetId,takerAmountFilled,transactionHash,blockNumber,logIndex\n"
        "1780000000,0xm,0,1000000,0xt,1001,2000000,0xtx1,90000001,5\n"
        "1780000001,0xm,0,3000000,0xt,1001,6000000,0xtx2,90000002,6\n"
    )
    monkeypatch.setattr(plive, "ORDERS_CSV", str(orders_csv))
    monkeypatch.setattr(plive, "TRADES_CSV", str(trades_csv))
    monkeypatch.setattr(plive, "PROCESS_CURSOR_FILE", str(cursor_json))
    monkeypatch.setattr(plive, "CHUNK_SIZE", 0)
    monkeypatch.setattr(plive, "get_lean_markets", lambda: _markets())
    monkeypatch.setattr(plive, "_discover_missing_tokens", lambda df: None)

    plive.process_live()
    before_bytes = trades_csv.read_bytes()
    orig_cur = json.loads(cursor_json.read_text())

    # 1. Boolean output_bytes=false MUST raise RuntimeError AND leave trades.csv completely untouched!
    bad_bool = dict(orig_cur, output_bytes=False)
    cursor_json.write_text(json.dumps(bad_bool))
    with pytest.raises(RuntimeError, match="invalid output_bytes"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes

    # 2. Empty {} cursor or marker missing resume key MUST raise RuntimeError without truncating!
    for bad_payload in ({}, {"output_bytes": 0}, {"output_bytes": True}, {"blockNumber": True, "logIndex": 1}):
        cursor_json.write_text(json.dumps(bad_payload))
        with pytest.raises(RuntimeError, match="Malformed process cursor"):
            plive.process_live()
        assert trades_csv.read_bytes() == before_bytes

    # 3. Codex R5 P1: processed rows/marker with output_bytes=0 OR mid-line/sub-header offset MUST NOT erase trades!
    bad_zero = dict(orig_cur, output_bytes=0, orders_rows_processed=2)
    cursor_json.write_text(json.dumps(bad_zero))
    with pytest.raises(RuntimeError, match="output_bytes=0 contradicts"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes

    bad_sub_hdr = dict(orig_cur, output_bytes=5)
    cursor_json.write_text(json.dumps(bad_sub_hdr))
    with pytest.raises(RuntimeError, match="below CSV header length"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes

    bad_mid_row = dict(orig_cur, output_bytes=len(before_bytes) - 3)
    cursor_json.write_text(json.dumps(bad_mid_row))
    with pytest.raises(RuntimeError, match="row boundary"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes

    # 4. Codex R6 P1: setting output_bytes to header newline or row 1 newline, or dropping
    #    timestamp/transactionHash MUST fail closed BEFORE truncating trades.csv!
    lines = before_bytes.splitlines(keepends=True)
    header_end = len(lines[0])
    row1_end = len(lines[0]) + len(lines[1])

    cursor_json.write_text(json.dumps(dict(orig_cur, output_bytes=header_end)))
    with pytest.raises(RuntimeError, match="points to CSV header"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes

    cursor_json.write_text(json.dumps(dict(orig_cur, output_bytes=row1_end)))
    with pytest.raises(RuntimeError, match="refusing to truncate"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes

    # Missing timestamp or transactionHash on a (blockNumber, logIndex) cursor MUST NOT KeyError after truncate!
    missing_ts = dict(orig_cur)
    missing_ts.pop("timestamp", None)
    cursor_json.write_text(json.dumps(missing_ts))
    with pytest.raises(RuntimeError, match="missing timestamp"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes

    missing_tx = dict(orig_cur)
    missing_tx.pop("transactionHash", None)
    cursor_json.write_text(json.dumps(missing_tx))
    with pytest.raises(RuntimeError, match="missing transactionHash"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes


def test_codex_r7_legacy_3ee0958_checkpoint_same_tx_rejects_truncating_to_row1(tmp_path, monkeypatch):
    """Codex R7 P1 #1: A 3ee0958 checkpoint lacking output_rows with 3 fills sharing a transaction
    and timestamp MUST validate row count against orders_rows_processed before truncating."""
    import json
    import update_utils.process_live as plive

    orders_csv = tmp_path / "orderFilled.csv"
    trades_csv = tmp_path / "trades.csv"
    cursor_json = tmp_path / "process_cursor.json"
    orders_csv.write_text(
        "timestamp,maker,makerAssetId,makerAmountFilled,taker,takerAssetId,takerAmountFilled,transactionHash,blockNumber,logIndex\n"
        "1780000000,0xm,0,1000000,0xt,1001,2000000,0xsame,90000001,5\n"
        "1780000000,0xm,0,2000000,0xt,1001,4000000,0xsame,90000001,6\n"
        "1780000000,0xm,0,3000000,0xt,1001,6000000,0xsame,90000001,7\n"
    )
    monkeypatch.setattr(plive, "ORDERS_CSV", str(orders_csv))
    monkeypatch.setattr(plive, "TRADES_CSV", str(trades_csv))
    monkeypatch.setattr(plive, "PROCESS_CURSOR_FILE", str(cursor_json))
    monkeypatch.setattr(plive, "CHUNK_SIZE", 0)
    monkeypatch.setattr(plive, "get_lean_markets", lambda: _markets())
    monkeypatch.setattr(plive, "_discover_missing_tokens", lambda df: None)

    plive.process_live()
    before_bytes = trades_csv.read_bytes()
    lines = before_bytes.splitlines(keepends=True)
    assert len(lines) == 4  # header + 3 rows
    row1_end = len(lines[0]) + len(lines[1])

    # Downgrade cursor to 3ee0958 schema (strip output_rows, last_trade_*) and point output_bytes to row 1!
    legacy_cur = json.loads(cursor_json.read_text())
    legacy_cur.pop("output_rows", None)
    legacy_cur.pop("last_trade_tx_hash", None)
    legacy_cur.pop("last_trade_timestamp", None)
    legacy_cur["output_bytes"] = row1_end
    cursor_json.write_text(json.dumps(legacy_cur))

    with pytest.raises(RuntimeError, match="expected 3; refusing to truncate"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes


def test_codex_r8_rejects_truncation_when_output_rows_absent_and_orders_rows_processed_null(tmp_path, monkeypatch):
    """Codex R8 P1 #1: With output_rows absent AND orders_rows_processed=null, pointing output_bytes
    to row 1 of 3 fills sharing a transaction MUST fail closed without truncating trades.csv."""
    import json
    import update_utils.process_live as plive

    orders_csv = tmp_path / "orderFilled.csv"
    trades_csv = tmp_path / "trades.csv"
    cursor_json = tmp_path / "process_cursor.json"
    orders_csv.write_text(
        "timestamp,maker,makerAssetId,makerAmountFilled,taker,takerAssetId,takerAmountFilled,transactionHash,blockNumber,logIndex\n"
        "1780000000,0xm,0,1000000,0xt,1001,2000000,0xsame,90000001,5\n"
        "1780000000,0xm,0,2000000,0xt,1001,4000000,0xsame,90000001,6\n"
        "1780000000,0xm,0,3000000,0xt,1001,6000000,0xsame,90000001,7\n"
    )
    monkeypatch.setattr(plive, "ORDERS_CSV", str(orders_csv))
    monkeypatch.setattr(plive, "TRADES_CSV", str(trades_csv))
    monkeypatch.setattr(plive, "PROCESS_CURSOR_FILE", str(cursor_json))
    monkeypatch.setattr(plive, "CHUNK_SIZE", 0)
    monkeypatch.setattr(plive, "get_lean_markets", lambda: _markets())
    monkeypatch.setattr(plive, "_discover_missing_tokens", lambda df: None)

    plive.process_live()
    before_bytes = trades_csv.read_bytes()
    lines = before_bytes.splitlines(keepends=True)
    assert len(lines) == 4  # header + 3 fills
    row1_end = len(lines[0]) + len(lines[1])

    cur = json.loads(cursor_json.read_text())
    cur.pop("output_rows", None)
    cur["orders_rows_processed"] = None
    cur.pop("last_trade_tx_hash", None)
    cur.pop("last_trade_timestamp", None)
    cur["output_bytes"] = row1_end
    cursor_json.write_text(json.dumps(cur))

    with pytest.raises(RuntimeError, match="without committed row count proof"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes


def test_codex_r9_p1_1_and_p1_2_destructive_truncation_logindex_corruption_and_legacy_same_tx_migration(tmp_path, monkeypatch):
    """Codex R9 P1-1 & P1-2:
    1) P1-1a: output_rows=0 + output_bytes=header_end with fill 3's marker MUST fail closed (never wipe all trades).
    2) P1-1b: output_rows=1 + output_bytes=row1_end with fill 3's marker MUST fail closed (never lose 2 fills).
    3) P1-1c: Single-field corruption changing logIndex from 7->6 while count=3 MUST fail closed (never duplicate fill 3).
    4) P1-2: Legacy migration without process_cursor.json when 2 fills were processed and 2 more share the
       same (timestamp, transactionHash, maker, taker) MUST resume at row 3 and keep all 4 fills."""
    import json
    import update_utils.process_live as plive

    orders_csv = tmp_path / "orderFilled.csv"
    trades_csv = tmp_path / "trades.csv"
    cursor_json = tmp_path / "process_cursor.json"
    orders_csv.write_text(
        "timestamp,maker,makerAssetId,makerAmountFilled,taker,takerAssetId,takerAmountFilled,transactionHash,blockNumber,logIndex\n"
        "1780000000,0xm,0,1000000,0xt,1001,2000000,0xsame,90000001,5\n"
        "1780000000,0xm,0,2000000,0xt,1001,4000000,0xsame,90000001,6\n"
        "1780000000,0xm,0,3000000,0xt,1001,6000000,0xsame,90000001,7\n"
    )
    monkeypatch.setattr(plive, "ORDERS_CSV", str(orders_csv))
    monkeypatch.setattr(plive, "TRADES_CSV", str(trades_csv))
    monkeypatch.setattr(plive, "PROCESS_CURSOR_FILE", str(cursor_json))
    monkeypatch.setattr(plive, "CHUNK_SIZE", 0)
    monkeypatch.setattr(plive, "get_lean_markets", lambda: _markets())
    monkeypatch.setattr(plive, "_discover_missing_tokens", lambda df: None)

    plive.process_live()
    before_bytes = trades_csv.read_bytes()
    orig_cur = json.loads(cursor_json.read_text())
    lines = before_bytes.splitlines(keepends=True)
    header_end = len(lines[0])
    row1_end = len(lines[0]) + len(lines[1])

    # P1-1a: orders_rows_processed=null, output_rows=0, output_bytes=header_end with fill 3 marker -> REJECT!
    bad0 = dict(orig_cur, orders_rows_processed=None, output_rows=0, output_bytes=header_end)
    cursor_json.write_text(json.dumps(bad0))
    with pytest.raises(RuntimeError, match="output_rows=0 contradicts"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes

    # P1-1b: orders_rows_processed=null, output_rows=1, output_bytes=row1_end with fill 3 marker -> REJECT!
    bad1 = dict(orig_cur, orders_rows_processed=None, output_rows=1, output_bytes=row1_end)
    cursor_json.write_text(json.dumps(bad1))
    with pytest.raises(RuntimeError, match="refusing to truncate or duplicate"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes

    # P1-1c: Single-field corruption logIndex 7 -> 6 with a 4th fill appended -> REJECT (never [1,2,3,3,4])!
    with open(orders_csv, "a") as f:
        f.write("1780000000,0xm,0,4000000,0xt,1001,8000000,0xsame,90000001,8\n")
    bad_li = dict(orig_cur, logIndex=6)
    cursor_json.write_text(json.dumps(bad_li))
    with pytest.raises(RuntimeError, match="refusing to truncate or duplicate"):
        plive.process_live()
    assert trades_csv.read_bytes() == before_bytes

    # P1-2: Legacy migration without process_cursor.json (2 fills in trades.csv + 2 more identical-tx fills in orderFilled.csv)
    cursor_json.unlink()
    trades_csv.write_bytes(lines[0] + lines[1] + lines[2])  # exact first 2 fills
    plive.process_live()
    out = pl.read_csv(trades_csv)
    assert out["usd_amount"].to_list() == pytest.approx([1.0, 2.0, 3.0, 4.0])


def test_codex_r10_3ee0958_offset_without_counts_torn_no_cursor_zero_contradictory_nan_and_eio(tmp_path, monkeypatch):
    """Codex R10 findings in process_live:
    1) Real 3ee0958 checkpoint (output_bytes + marker, no output_rows/orders_rows_processed) across
       all batch sizes (0, 1, 2, 3, 4, 5) must preserve exact [1, 2, 3, 4] without skipping/duplicating.
    2) Torn final row in trades.csv with NO process_cursor.json must raise RuntimeError (never re-append history).
    3) Contradictory zero cursor (output_bytes=0, orders_rows_processed=0, output_rows=3, last_trade_*) must raise.
    4) NaN amount in final committed trades.csv row must fail closed instead of passing NaN comparisons.
    5) Transient EIO reading orderFilled.csv during cursor validation must propagate (never swallowed by os.path.exists)."""
    import errno
    import json
    import os
    import update_utils.process_live as plive

    orders_csv = tmp_path / "orderFilled.csv"
    trades_csv = tmp_path / "trades.csv"
    cursor_json = tmp_path / "process_cursor.json"
    header = "timestamp,maker,makerAssetId,makerAmountFilled,taker,takerAssetId,takerAmountFilled,transactionHash,blockNumber,logIndex\n"
    rows = [
        f"1780000000,0xm,0,{i * 1_000_000},0xt,1001,{i * 2_000_000},0xsame,90000001,{i}\n"
        for i in range(1, 5)
    ]
    monkeypatch.setattr(plive, "ORDERS_CSV", str(orders_csv))
    monkeypatch.setattr(plive, "TRADES_CSV", str(trades_csv))
    monkeypatch.setattr(plive, "PROCESS_CURSOR_FILE", str(cursor_json))
    monkeypatch.setattr(plive, "get_lean_markets", lambda: _markets())
    monkeypatch.setattr(plive, "_discover_missing_tokens", lambda df: None)

    # 1) Real 3ee0958 offset-no-count checkpoint across every CHUNK_SIZE
    for batch_sz in (0, 1, 2, 3, 4, 5):
        if trades_csv.exists():
            trades_csv.unlink()
        if cursor_json.exists():
            cursor_json.unlink()
        orders_csv.write_text(header + "".join(rows[:2]))
        monkeypatch.setattr(plive, "CHUNK_SIZE", 0)
        plive.process_live()
        cur = json.loads(cursor_json.read_text())
        legacy_3ee = {
            "timestamp": cur["timestamp"],
            "transactionHash": cur["transactionHash"],
            "maker": cur["maker"],
            "taker": cur["taker"],
            "output_bytes": trades_csv.stat().st_size,
        }
        cursor_json.write_text(json.dumps(legacy_3ee))
        orders_csv.write_text(header + "".join(rows))
        monkeypatch.setattr(plive, "CHUNK_SIZE", batch_sz)
        plive.process_live()
        assert pl.read_csv(trades_csv)["usd_amount"].to_list() == pytest.approx([1.0, 2.0, 3.0, 4.0])
        # Second idempotent run must also succeed with exact [1, 2, 3, 4]
        plive.process_live()
        assert pl.read_csv(trades_csv)["usd_amount"].to_list() == pytest.approx([1.0, 2.0, 3.0, 4.0])

    # 2) Torn final row with NO cursor must fail closed (never fall back to row 0)
    monkeypatch.setattr(plive, "CHUNK_SIZE", 0)
    orders_csv.write_text(header + "".join(rows[:3]))
    trades_csv.unlink()
    cursor_json.unlink()
    plive.process_live()
    orig_trades = trades_csv.read_bytes()
    orig_cur = json.loads(cursor_json.read_text())
    cursor_json.unlink()
    for tail in (b"\n", b"2026-12", b"2026,1", b"2026,1,0xm\n"):
        trades_csv.write_bytes(orig_trades + tail)
        with pytest.raises(RuntimeError, match="Malformed"):
            plive.process_live()
        assert trades_csv.read_bytes() == orig_trades + tail

    # 3) Contradictory zero cursor (output_bytes=0, orders_rows_processed=0, output_rows=3, last_trade_*) -> REJECT!
    trades_csv.write_bytes(orig_trades)
    cursor_json.write_text(json.dumps({
        "output_bytes": 0,
        "orders_rows_processed": 0,
        "output_rows": 3,
        "last_trade_tx_hash": "0xsame",
        "last_trade_timestamp": orig_cur["timestamp"],
    }))
    with pytest.raises(RuntimeError, match="Malformed process cursor"):
        plive.process_live()
    assert trades_csv.read_bytes() == orig_trades

    # 4) NaN in final committed trades.csv row -> REJECT!
    bad_nan = orig_trades.replace(b",3.0,6.0,", b",NaN,6.0,")
    assert bad_nan != orig_trades
    trades_csv.write_bytes(bad_nan)
    cursor_json.write_text(json.dumps(dict(orig_cur, output_bytes=len(bad_nan))))
    orders_csv.write_text(header + "".join(rows))
    with pytest.raises(RuntimeError, match="contradict orderFilled"):
        plive.process_live()

    # 5) Transient EIO reading orderFilled.csv in _validate_cursor_against_orders must raise OSError immediately
    trades_csv.write_bytes(orig_trades)
    cursor_json.write_text(json.dumps(orig_cur))
    real_open = open

    def eio_orders(fp, *a, **kw):
        if str(fp) == str(orders_csv):
            raise OSError(errno.EIO, "transient disk error", str(fp))
        return real_open(fp, *a, **kw)

    monkeypatch.setattr("builtins.open", eio_orders)
    with pytest.raises(OSError, match="transient disk error"):
        plive._validate_trades_csv_prefix(str(trades_csv), len(orig_trades), dict(orig_cur, timestamp=pl.Series([orig_cur["timestamp"]]).to_list()[0]))



