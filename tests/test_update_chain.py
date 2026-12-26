"""Tier-1 unit tests for the HyperSync decode logic in update_chain.

The most safety-critical piece is _decode_log's side->asset mapping: a flip
would silently mislabel every trade. We build synthetic OrderFilled logs with
eth_abi.encode (a real dependency) so decode is checked against known inputs.
"""

import json
import types

import hypersync
import pytest
from eth_abi import encode as abi_encode

import update_utils.update_chain as uc
from update_utils.update_chain import (
    _DATA_TYPES,
    _as_int,
    _build_query,
    _decode_log,
    _fmt_ts,
    _hex_to_bytes,
)


class TestFmtTs:
    def test_epoch(self):
        assert _fmt_ts(0) == "1970-01-01 00:00:00"

    def test_known_utc(self):
        # 1_700_000_000 = 2023-11-14 22:13:20 UTC
        assert _fmt_ts(1_700_000_000) == "2023-11-14 22:13:20"


def _topic_addr(addr_40hex: str) -> str:
    """A 20-byte address left-padded to a 32-byte topic, as a hex string."""
    return "0x" + "00" * 12 + addr_40hex


def _make_log(side, token_id, maker_amt, taker_amt,
              maker="aa" * 20, taker="bb" * 20,
              block_number=100, log_index=7, tx_hash="0x" + "cd" * 32):
    data = abi_encode(
        _DATA_TYPES,
        [side, token_id, maker_amt, taker_amt, 0, b"\x00" * 32, b"\x00" * 32],
    )
    return types.SimpleNamespace(
        topics=["0xsig", "0xorderhash", _topic_addr(maker), _topic_addr(taker)],
        data="0x" + data.hex(),
        block_number=block_number,
        log_index=log_index,
        transaction_hash=tx_hash,
    )


class TestAsInt:
    def test_int_passthrough(self):
        assert _as_int(123) == 123

    def test_hex_string(self):
        assert _as_int("0x10") == 16

    def test_decimal_string(self):
        assert _as_int("42") == 42

    def test_invalid_raises(self):
        with pytest.raises(TypeError):
            _as_int(1.5)


class TestHexToBytes:
    def test_with_prefix(self):
        assert _hex_to_bytes("0x0a0b") == b"\x0a\x0b"

    def test_without_prefix(self):
        assert _hex_to_bytes("0a0b") == b"\x0a\x0b"


class TestDecodeLog:
    def test_maker_buys_side0(self):
        # side=0 -> maker pays USDC (makerAssetId "0"), receives the outcome token
        log = _make_log(side=0, token_id=12345, maker_amt=3_400_000, taker_amt=5_000_000)
        ts, maker, maker_aid, maker_amt, taker, taker_aid, taker_amt, txh, bn, li = _decode_log(
            log, {100: 1_700_000_000}
        )
        assert ts == 1_700_000_000
        assert maker == "0x" + "aa" * 20
        assert taker == "0x" + "bb" * 20
        assert maker_aid == "0"
        assert taker_aid == "12345"
        assert maker_amt == "3400000"
        assert taker_amt == "5000000"
        assert txh == "0x" + "cd" * 32
        assert bn == 100
        assert li == 7

    def test_maker_sells_side1(self):
        # side=1 -> maker gives the token, receives USDC (takerAssetId "0")
        log = _make_log(side=1, token_id=999, maker_amt=5_000_000, taker_amt=3_400_000)
        _, _, maker_aid, _, _, taker_aid, _, _, _, _ = _decode_log(log, {100: 1})
        assert maker_aid == "999"
        assert taker_aid == "0"

    def test_addresses_lowercased(self):
        log = _make_log(side=0, token_id=1, maker_amt=1, taker_amt=1,
                        maker="AB" * 20, taker="CD" * 20)
        row = _decode_log(log, {100: 1})
        assert row[1] == "0x" + "ab" * 20
        assert row[4] == "0x" + "cd" * 20

    def test_txhash_gets_0x_prefix(self):
        log = _make_log(side=0, token_id=1, maker_amt=1, taker_amt=1, tx_hash="ef" * 32)
        assert _decode_log(log, {100: 1})[7] == "0x" + "ef" * 32

    def test_block_number_as_hex(self):
        log = _make_log(side=0, token_id=1, maker_amt=1, taker_amt=1, block_number="0x64")
        assert _decode_log(log, {100: 1_234})[0] == 1_234


class TestBuildQuery:
    def test_constructs_query(self):
        # to_block is exclusive in HyperSync, so the helper passes to_block + 1.
        q = _build_query(100, 200)
        assert isinstance(q, hypersync.Query)
        assert len(q.logs) == 1
        assert set(q.logs[0].address) == {
            uc.CTF_EXCHANGE_V2,
            uc.NEGRISK_EXCHANGE_V2,
            uc.EXCHANGE_V3,
        }

    def test_custom_addresses(self):
        q = _build_query(100, 200, addresses=[uc.EXCHANGE_V3])
        assert q.logs[0].address == [uc.EXCHANGE_V3]


class TestCursor:
    def test_save_load_roundtrip(self, tmp_path, monkeypatch):
        monkeypatch.setattr(uc, "CURSOR_FILE", str(tmp_path / "cursor.json"))
        uc._save_cursor(90_000_000, 7890)
        assert uc._load_cursor() == (90_000_000, 7890)
        state = uc._load_cursor_state()
        assert state["exchanges"] == list(uc.EXCHANGE_CONTRACTS)
        assert uc._pending_backfill_plan(state) is None

    def test_legacy_without_csv_bytes(self, tmp_path, monkeypatch):
        p = tmp_path / "cursor.json"
        p.write_text(json.dumps({"last_block": 90_000_000}))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(p))
        assert uc._load_cursor() == (90_000_000, None)
        state = uc._load_cursor_state()
        # Legacy single-contract cursor schedules backfill for Neg Risk V2 + Exchange V3
        assert state["exchanges"] == [uc.CTF_EXCHANGE_V2]
        plan = uc._pending_backfill_plan(state)
        assert plan == {
            "addresses": [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3],
            "from_block": uc.V2_GENESIS_BLOCK,
            "to_block": 89_999_999,
        }

    def test_resumes_interrupted_backfill(self, tmp_path, monkeypatch):
        p = tmp_path / "cursor.json"
        p.write_text(
            json.dumps(
                {
                    "last_block": 90_000_000,
                    "csv_bytes": 1234,
                    "exchanges": [uc.CTF_EXCHANGE_V2],
                    "backfill": {
                        "addresses": [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3],
                        "next_block": 87_000_000,
                        "to_block": 89_999_999,
                    },
                }
            )
        )
        monkeypatch.setattr(uc, "CURSOR_FILE", str(p))
        plan = uc._pending_backfill_plan(uc._load_cursor_state())
        assert plan == {
            "addresses": [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3],
            "from_block": 87_000_000,
            "to_block": 89_999_999,
        }

    def test_missing_returns_genesis(self, tmp_path, monkeypatch):
        monkeypatch.setattr(uc, "CURSOR_FILE", str(tmp_path / "nope.json"))
        assert uc._load_cursor() == (uc.V2_GENESIS_BLOCK, None)
        assert uc._pending_backfill_plan(uc._load_cursor_state()) is None

    def test_below_genesis_ignored(self, tmp_path, monkeypatch):
        p = tmp_path / "cursor.json"
        p.write_text(json.dumps({"last_block": 1, "csv_bytes": 5}))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(p))
        assert uc._load_cursor() == (uc.V2_GENESIS_BLOCK, None)

    def test_atomic_write_leaves_no_tmp(self, tmp_path, monkeypatch):
        cf = tmp_path / "cursor.json"
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cf))
        uc._save_cursor(88_000_000, 100)
        assert cf.exists()
        assert not (tmp_path / "cursor.json.tmp").exists()


class TestRunUpgradeCatchup:
    def test_legacy_cursor_catches_up_negrisk_and_v3_then_streams_all(self, tmp_path, monkeypatch):
        import asyncio

        out_dir = tmp_path / "data"
        out_dir.mkdir()
        out_csv = out_dir / "orderFilled.csv"
        cur_json = out_dir / "cursor_state.json"

        out_csv.write_text(",".join(uc.COLUMNS) + "\n")
        cur_json.write_text(json.dumps({"last_block": uc.V2_GENESIS_BLOCK + 50, "csv_bytes": out_csv.stat().st_size}))

        monkeypatch.setattr(uc, "OUTPUT_DIR", str(out_dir))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        recorded_queries = []

        class FakeReceiver:
            def __init__(self, responses):
                self._responses = list(responses)

            async def recv(self):
                return self._responses.pop(0) if self._responses else None

        class FakeClient:
            def __init__(self, cfg):
                pass

            async def get_height(self):
                return uc.V2_GENESIS_BLOCK + 120  # safe_height = +100

            async def stream(self, query, cfg):
                recorded_queries.append((query.from_block, query.to_block, list(query.logs[0].address)))
                if len(recorded_queries) == 1:
                    # Catchup batch for Neg Risk V2 + V3
                    bn = uc.V2_GENESIS_BLOCK + 10
                    log = _make_log(side=0, token_id=777, maker_amt=1_000_000, taker_amt=2_000_000, block_number=bn)
                    res = types.SimpleNamespace(
                        next_block=uc.V2_GENESIS_BLOCK + 50,
                        data=types.SimpleNamespace(
                            blocks=[types.SimpleNamespace(number=bn, timestamp=1_780_000_000)],
                            logs=[log],
                        ),
                    )
                    return FakeReceiver([res])
                # Main pass for all 3 exchanges
                bn = uc.V2_GENESIS_BLOCK + 80
                log = _make_log(side=1, token_id=888, maker_amt=5_000_000, taker_amt=3_000_000, block_number=bn)
                res = types.SimpleNamespace(
                    next_block=uc.V2_GENESIS_BLOCK + 101,
                    data=types.SimpleNamespace(
                        blocks=[types.SimpleNamespace(number=bn, timestamp=1_780_001_000)],
                        logs=[log],
                    ),
                )
                return FakeReceiver([res])

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", FakeClient)
        asyncio.run(uc._run())

        assert len(recorded_queries) == 2
        # Pass 1: only newly added contracts up to start_block - 1 (exclusive = start_block)
        assert recorded_queries[0] == (
            uc.V2_GENESIS_BLOCK,
            uc.V2_GENESIS_BLOCK + 50,
            [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3],
        )
        # Pass 2: all 3 contracts from start_block to safe_height (exclusive = safe_height + 1)
        assert recorded_queries[1] == (
            uc.V2_GENESIS_BLOCK + 50,
            uc.V2_GENESIS_BLOCK + 101,
            list(uc.EXCHANGE_CONTRACTS),
        )
        lines = out_csv.read_text().strip().splitlines()
        assert len(lines) == 3  # header + 1 catchup + 1 main
        final_state = json.loads(cur_json.read_text())
        assert final_state["last_block"] == uc.V2_GENESIS_BLOCK + 101
        assert final_state["exchanges"] == list(uc.EXCHANGE_CONTRACTS)
        assert "backfill" not in final_state

    def test_crash_after_final_catchup_checkpoint_does_not_restart_at_genesis(self, tmp_path, monkeypatch):
        """Codex R1 P1: crashing after the final batch checkpoint (`next_block == to_block + 1`)
        must promote exchanges to complete instead of restarting catch-up at V2_GENESIS_BLOCK."""
        import asyncio
        cur_json = tmp_path / "cursor_state.json"
        out_csv = tmp_path / "orderFilled.csv"
        out_csv.write_text(",".join(uc.COLUMNS) + "\n")
        cur_json.write_text(json.dumps({
            "last_block": uc.V2_GENESIS_BLOCK + 50,
            "csv_bytes": out_csv.stat().st_size,
            "exchanges": [uc.CTF_EXCHANGE_V2],
            "backfill": {
                "addresses": [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3],
                "next_block": uc.V2_GENESIS_BLOCK + 50,
                "to_block": uc.V2_GENESIS_BLOCK + 49,
            },
        }))
        monkeypatch.setattr(uc, "OUTPUT_DIR", str(tmp_path))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        recorded_queries = []

        class FakeReceiver:
            async def recv(self):
                return None

        class FakeClient:
            def __init__(self, cfg):
                pass
            async def get_height(self):
                return uc.V2_GENESIS_BLOCK + 69  # safe_height = +49 < start_block (+50)
            async def stream(self, query, cfg):
                recorded_queries.append((query.from_block, query.to_block))
                return FakeReceiver()

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", FakeClient)
        asyncio.run(uc._run())

        assert recorded_queries == []
        final_state = json.loads(cur_json.read_text())
        assert final_state["exchanges"] == list(uc.EXCHANGE_CONTRACTS)
        assert "backfill" not in final_state

    def test_lagging_provider_preserves_original_boundary_and_never_marks_complete(self, tmp_path, monkeypatch):
        """Codex R1 P1: if provider only covers blocks 0..20 while target boundary is 0..49,
        progress must stop at 21 with to_block=49 preserved and exchanges NOT marked complete."""
        import asyncio
        cur_json = tmp_path / "cursor_state.json"
        out_csv = tmp_path / "orderFilled.csv"
        out_csv.write_text(",".join(uc.COLUMNS) + "\n")
        cur_json.write_text(json.dumps({
            "last_block": uc.V2_GENESIS_BLOCK + 50,
            "csv_bytes": out_csv.stat().st_size,
            "exchanges": [uc.CTF_EXCHANGE_V2],
        }))
        monkeypatch.setattr(uc, "OUTPUT_DIR", str(tmp_path))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        class FakeReceiver:
            def __init__(self, batches):
                self._batches = list(batches)
            async def recv(self):
                return self._batches.pop(0) if self._batches else None

        class FakeClient:
            def __init__(self, cfg):
                pass
            async def get_height(self):
                return uc.V2_GENESIS_BLOCK + 40  # safe_height = +20 (lagging behind target +49!)
            async def stream(self, query, cfg):
                bn = uc.V2_GENESIS_BLOCK + 10
                log = _make_log(side=0, token_id=777, maker_amt=1_000_000, taker_amt=2_000_000, block_number=bn, log_index=3)
                res = types.SimpleNamespace(
                    next_block=uc.V2_GENESIS_BLOCK + 21,
                    data=types.SimpleNamespace(
                        blocks=[types.SimpleNamespace(number=bn, timestamp=1_780_000_000)],
                        logs=[log],
                    ),
                )
                return FakeReceiver([res])

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", FakeClient)
        asyncio.run(uc._run())

        final_state = json.loads(cur_json.read_text())
        assert final_state["exchanges"] == [uc.CTF_EXCHANGE_V2]
        assert final_state["backfill"] == {
            "addresses": [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3],
            "next_block": uc.V2_GENESIS_BLOCK + 21,
            "to_block": uc.V2_GENESIS_BLOCK + 49,
        }

    def test_upgrading_lagging_6ecf24e_checkpoint_recovers_original_boundary_without_skipping(self, tmp_path, monkeypatch):
        """Codex R2 P1: upgrading a lagging 6ecf24e checkpoint with relative last_block=50,
        next_block=21, and clamped to_block=20 must recover to_block=49 (last_block - 1)
        so blocks 21..49 are fetched instead of prematurely marking exchanges complete."""
        import asyncio
        cur_json = tmp_path / "cursor_state.json"
        out_csv = tmp_path / "orderFilled.csv"
        out_csv.write_text(",".join(uc.COLUMNS) + "\n")
        cur_json.write_text(json.dumps({
            "last_block": uc.V2_GENESIS_BLOCK + 50,
            "csv_bytes": out_csv.stat().st_size,
            "exchanges": [uc.CTF_EXCHANGE_V2],
            "backfill": {
                "addresses": [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3],
                "next_block": uc.V2_GENESIS_BLOCK + 21,
                "to_block": uc.V2_GENESIS_BLOCK + 20,  # clamped by old 6ecf24e during lag
            },
        }))
        monkeypatch.setattr(uc, "OUTPUT_DIR", str(tmp_path))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        # 1. If provider is STILL lagging at safe_height=+20, must NOT promote or skip 21..49!
        class LagClient:
            def __init__(self, cfg):
                pass
            async def get_height(self):
                return uc.V2_GENESIS_BLOCK + 40  # safe_height = +20
            async def stream(self, query, cfg):
                raise AssertionError("should not stream while bf_from > bf_to")

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", LagClient)
        asyncio.run(uc._run())
        mid_state = json.loads(cur_json.read_text())
        assert mid_state["exchanges"] == [uc.CTF_EXCHANGE_V2]
        assert mid_state["backfill"]["next_block"] == uc.V2_GENESIS_BLOCK + 21
        assert mid_state["backfill"]["to_block"] == uc.V2_GENESIS_BLOCK + 49

        # 2. Once provider catches up past +50, must stream exact 21..49 (exclusive +50) then main +50..+60
        recorded_queries = []

        class FakeReceiver:
            def __init__(self, batches):
                self._batches = list(batches)
            async def recv(self):
                return self._batches.pop(0) if self._batches else None

        class CaughtUpClient:
            def __init__(self, cfg):
                pass
            async def get_height(self):
                return uc.V2_GENESIS_BLOCK + 80  # safe_height = +60
            async def stream(self, query, cfg):
                recorded_queries.append((query.from_block, query.to_block, list(query.logs[0].address)))
                if len(recorded_queries) == 1:
                    bn = uc.V2_GENESIS_BLOCK + 35
                    log = _make_log(side=0, token_id=999, maker_amt=1_000_000, taker_amt=2_000_000, block_number=bn, log_index=1)
                    return FakeReceiver([types.SimpleNamespace(
                        next_block=uc.V2_GENESIS_BLOCK + 50,
                        data=types.SimpleNamespace(
                            blocks=[types.SimpleNamespace(number=bn, timestamp=1_780_000_500)],
                            logs=[log],
                        ),
                    )])
                return FakeReceiver([types.SimpleNamespace(
                    next_block=uc.V2_GENESIS_BLOCK + 61,
                    data=types.SimpleNamespace(blocks=[], logs=[]),
                )])

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", CaughtUpClient)
        asyncio.run(uc._run())

        assert recorded_queries[0] == (
            uc.V2_GENESIS_BLOCK + 21,
            uc.V2_GENESIS_BLOCK + 50,
            [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3],
        )
        assert recorded_queries[1] == (
            uc.V2_GENESIS_BLOCK + 50,
            uc.V2_GENESIS_BLOCK + 61,
            list(uc.EXCHANGE_CONTRACTS),
        )
        final_state = json.loads(cur_json.read_text())
        assert final_state["exchanges"] == list(uc.EXCHANGE_CONTRACTS)
        assert "backfill" not in final_state
        assert final_state["last_block"] == uc.V2_GENESIS_BLOCK + 61

    def test_first_checkpoint_interrupt_unreadable_cursor_and_short_csv_rejected(self, tmp_path, monkeypatch):
        """Codex R3 P1:
        1) Interrupting before the very first batch cursor commit must truncate back to the
           checkpointed CSV header on restart so zero fills are duplicated.
        2) One unreadable/corrupt cursor_state.json read failure must abort (never fall back to genesis).
        3) A CSV shorter than committed csv_bytes must be rejected."""
        import asyncio
        cur_json = tmp_path / "cursor_state.json"
        out_csv = tmp_path / "orderFilled.csv"
        monkeypatch.setattr(uc, "OUTPUT_DIR", str(tmp_path))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        class FakeReceiver:
            def __init__(self, batches):
                self._batches = list(batches)
            async def recv(self):
                return self._batches.pop(0) if self._batches else None

        class OneFillClient:
            def __init__(self, cfg):
                pass
            async def get_height(self):
                return uc.V2_GENESIS_BLOCK + 30  # safe_height = +10
            async def stream(self, query, cfg):
                bn = uc.V2_GENESIS_BLOCK + 5
                log = _make_log(side=0, token_id=777, maker_amt=1_000_000, taker_amt=2_000_000, block_number=bn, log_index=1)
                return FakeReceiver([types.SimpleNamespace(
                    next_block=uc.V2_GENESIS_BLOCK + 11,
                    data=types.SimpleNamespace(
                        blocks=[types.SimpleNamespace(number=bn, timestamp=1_780_000_000)],
                        logs=[log],
                    ),
                )])

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", OneFillClient)

        # 1. Allow header checkpoint save, then crash on first batch cursor commit AFTER rows written to CSV!
        real_save = uc._save_cursor
        saves = {"n": 0}

        def crash_on_first_batch_commit(*args, **kwargs):
            saves["n"] += 1
            if saves["n"] == 1:
                return real_save(*args, **kwargs)  # header checkpoint
            raise RuntimeError("simulated power loss before first batch cursor commit")

        monkeypatch.setattr(uc, "_save_cursor", crash_on_first_batch_commit)
        with pytest.raises(RuntimeError, match="simulated power loss"):
            asyncio.run(uc._run())

        # Uncommitted row is on disk while cursor is checkpointed at header bytes
        assert len(out_csv.read_text().strip().splitlines()) == 2

        # Restart cleanly -> truncates uncommitted row and writes fill ONCE (header + 1 row, zero duplicate!)
        monkeypatch.setattr(uc, "_save_cursor", real_save)
        asyncio.run(uc._run())
        assert len(out_csv.read_text().strip().splitlines()) == 2

        # 2. Corrupt/unreadable cursor_state.json -> MUST raise RuntimeError, never re-backfill from genesis!
        saved_cursor_text = cur_json.read_text()
        cur_json.write_text("{corrupt-json")
        with pytest.raises(RuntimeError, match="Unreadable cursor file"):
            asyncio.run(uc._run())
        cur_json.write_text(saved_cursor_text)

        # 3. Short CSV (shorter than committed csv_bytes) -> MUST raise RuntimeError!
        out_csv.write_text("short\n")
        cur_data = json.loads(cur_json.read_text())
        cur_data["last_block"] = uc.V2_GENESIS_BLOCK + 5  # ensure _run doesn't return early as up-to-date
        cur_json.write_text(json.dumps(cur_data))
        with pytest.raises(RuntimeError, match="shorter than committed cursor"):
            asyncio.run(uc._run())

    def test_rejects_empty_dict_and_boolean_offsets_without_duplicating(self, tmp_path, monkeypatch):
        """Codex R4 P1 & R5 P1/P2: {} must NOT be accepted, boolean/zero/mid-row csv_bytes and
        below-genesis cursor with existing CSV must fail offline BEFORE HyperSync or truncation."""
        import asyncio
        cur_json = tmp_path / "cursor_state.json"
        out_csv = tmp_path / "orderFilled.csv"
        out_csv.write_text(",".join(uc.COLUMNS) + "\n2026-01-01 00:00:00,0xm,0,1,0xt,1,1,0xh,84902358,1\n")
        before_bytes = out_csv.read_bytes()
        monkeypatch.setattr(uc, "OUTPUT_DIR", str(tmp_path))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        class NeverCalledClient:
            def __init__(self, cfg):
                raise AssertionError("HyperSync must not be called before cursor & CSV validation")

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", NeverCalledClient)

        for bad in (
            {},
            {"last_block": False},
            {"last_block": True},
            {"last_block": 1},  # below-genesis while orderFilled.csv already has fill 1!
            {"last_block": uc.V2_GENESIS_BLOCK + 10, "csv_bytes": 0},
            {"last_block": uc.V2_GENESIS_BLOCK + 10, "csv_bytes": 5},  # inside header!
            {"last_block": uc.V2_GENESIS_BLOCK + 10, "csv_bytes": len(before_bytes) - 3},  # mid-row!
            {"last_block": uc.V2_GENESIS_BLOCK + 10, "csv_bytes": False},
            {"last_block": uc.V2_GENESIS_BLOCK + 10, "csv_bytes": True},
            {"last_block": uc.V2_GENESIS_BLOCK + 10, "csv_bytes": -1},
            {"last_block": uc.V2_GENESIS_BLOCK + 10, "exchanges": []},
            {"last_block": uc.V2_GENESIS_BLOCK + 10, "backfill": {"addresses": [uc.EXCHANGE_V3], "next_block": False, "to_block": 100}},
            {"last_block": uc.V2_GENESIS_BLOCK + 10, "backfill": {"addresses": [uc.EXCHANGE_V3], "next_block": 1, "to_block": 100}},
        ):
            cur_json.write_text(json.dumps(bad))
            with pytest.raises(RuntimeError, match="Malformed cursor"):
                asyncio.run(uc._run())
            assert out_csv.read_bytes() == before_bytes

    def test_codex_r6_rejects_legacy_missing_or_torn_csv_and_initializes_zero_byte_fresh_csv(self, tmp_path, monkeypatch):
        """Codex R6 P1:
        1) Legacy cursor without csv_bytes + missing CSV MUST fail offline (never resume at genesis+50).
        2) Legacy cursor without csv_bytes + torn final row MUST fail offline (never create 18-col row).
        3) Fresh zero-byte orderFilled.csv without cursor MUST initialize its CSV header cleanly."""
        import asyncio
        cur_json = tmp_path / "cursor_state.json"
        out_csv = tmp_path / "orderFilled.csv"
        monkeypatch.setattr(uc, "OUTPUT_DIR", str(tmp_path))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        class NeverCalledClient:
            def __init__(self, cfg):
                raise AssertionError("HyperSync must not be called on missing/torn legacy CSV")

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", NeverCalledClient)

        # 1. Legacy cursor without csv_bytes + missing orderFilled.csv -> fail closed offline!
        cur_json.write_text(json.dumps({"last_block": uc.V2_GENESIS_BLOCK + 50, "exchanges": list(uc.EXCHANGE_CONTRACTS)}))
        with pytest.raises(RuntimeError, match="missing or empty"):
            asyncio.run(uc._run())
        assert not out_csv.exists()

        # 2. Legacy cursor without csv_bytes + torn final row (missing newline AND truncated column count) -> fail closed!
        out_csv.write_text(",".join(uc.COLUMNS) + "\n2026-01-01 00:00:00,0xm,0,1,0xt")
        with pytest.raises(RuntimeError, match="row boundary"):
            asyncio.run(uc._run())
        out_csv.write_text(",".join(uc.COLUMNS) + "\n2026-01-01 00:00:00,0xm,0,1,0xt\n")
        with pytest.raises(RuntimeError, match="torn final row"):
            asyncio.run(uc._run())

        # 3. Fresh zero-byte orderFilled.csv with NO cursor -> initializes header and writes clean 10-col row!
        cur_json.unlink()
        out_csv.write_bytes(b"")

        class FakeReceiver:
            def __init__(self, batches):
                self._batches = list(batches)
            async def recv(self):
                return self._batches.pop(0) if self._batches else None

        class FreshClient:
            def __init__(self, cfg):
                pass
            async def get_height(self):
                return uc.V2_GENESIS_BLOCK + 30
            async def stream(self, query, cfg):
                bn = uc.V2_GENESIS_BLOCK + 5
                log = _make_log(side=0, token_id=777, maker_amt=1_000_000, taker_amt=2_000_000, block_number=bn, log_index=1)
                return FakeReceiver([types.SimpleNamespace(
                    next_block=uc.V2_GENESIS_BLOCK + 11,
                    data=types.SimpleNamespace(
                        blocks=[types.SimpleNamespace(number=bn, timestamp=1_780_000_000)],
                        logs=[log],
                    ),
                )])

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", FreshClient)
        asyncio.run(uc._run())
        rows = [ln.split(",") for ln in out_csv.read_text().strip().splitlines()]
        assert rows[0] == uc.COLUMNS
        assert len(rows) == 2
        assert len(rows[1]) == len(uc.COLUMNS)

    def test_codex_r7_rejects_truncating_committed_row_uncommitted_legacy_tail_and_9col_header(self, tmp_path, monkeypatch):
        """Codex R7 P1 #2:
        1) A valid row boundary inside committed data MUST NOT silently drop row 2.
        2) A complete uncommitted legacy tail (blockNumber >= last_block) MUST NOT be adopted & duplicated.
        3) A 9-column header MUST be rejected (only exact 8-col or 10-col schemas allowed)."""
        import asyncio
        cur_json = tmp_path / "cursor_state.json"
        out_csv = tmp_path / "orderFilled.csv"
        monkeypatch.setattr(uc, "OUTPUT_DIR", str(tmp_path))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        class NeverCalledClient:
            def __init__(self, cfg):
                raise AssertionError("HyperSync must not be called on boundary/schema violation")

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", NeverCalledClient)

        # 1. Valid row boundary inside committed data (row 2 has block < last_block) -> MUST NOT drop row 2!
        hdr_s = ",".join(uc.COLUMNS) + "\n"
        r1 = f"2026-01-01 00:00:00,0xm,0,1,0xt,1,1,0xh1,{uc.V2_GENESIS_BLOCK + 5},1\n"
        r2 = f"2026-01-01 00:00:01,0xm,0,2,0xt,1,2,0xh2,{uc.V2_GENESIS_BLOCK + 8},2\n"
        out_csv.write_text(hdr_s + r1 + r2)
        before_bytes = out_csv.read_bytes()
        cur_json.write_text(json.dumps({
            "last_block": uc.V2_GENESIS_BLOCK + 10,
            "csv_bytes": len((hdr_s + r1).encode()),
            "exchanges": list(uc.EXCHANGE_CONTRACTS),
        }))
        with pytest.raises(RuntimeError, match="falls inside committed data"):
            asyncio.run(uc._run())
        assert out_csv.read_bytes() == before_bytes

        # 2. Complete uncommitted legacy tail (final row blockNumber >= last_block without csv_bytes) -> reject!
        cur_json.write_text(json.dumps({
            "last_block": uc.V2_GENESIS_BLOCK + 8,  # row 2 IS at +8 (uncommitted!)
            "exchanges": list(uc.EXCHANGE_CONTRACTS),
        }))
        with pytest.raises(RuntimeError, match="uncommitted tail"):
            asyncio.run(uc._run())
        assert out_csv.read_bytes() == before_bytes

        # 3. 9-column header (missing logIndex) -> MUST be rejected (never accept 8-col appends onto 9-col header)!
        hdr9 = ",".join(uc.COLUMNS[:9]) + "\n"
        r9 = f"2026-01-01 00:00:00,0xm,0,1,0xt,1,1,0xh1,{uc.V2_GENESIS_BLOCK + 5}\n"
        out_csv.write_text(hdr9 + r9)
        cur_json.write_text(json.dumps({
            "last_block": uc.V2_GENESIS_BLOCK + 10,
            "csv_bytes": out_csv.stat().st_size,
            "exchanges": list(uc.EXCHANGE_CONTRACTS),
        }))
        with pytest.raises(RuntimeError, match="exact 8-column or 10-column schema"):
            asyncio.run(uc._run())

    def test_codex_r8_rejects_ambiguous_8col_and_cross_exchange_backfill_boundaries(self, tmp_path, monkeypatch):
        """Codex R8 P1 #2:
        1) 8-col CSV with early row-aligned csv_bytes MUST reject truncation (never drop fill 2).
        2) 8-col CSV without csv_bytes MUST reject offset-less adoption (never duplicate interrupted fill).
        3) 10-col CSV with CTF block +8, +10 cursor (single-exchange backfill pending), and offset after +5
           MUST reject truncating committed CTF block +8."""
        import asyncio
        cur_json = tmp_path / "cursor_state.json"
        out_csv = tmp_path / "orderFilled.csv"
        monkeypatch.setattr(uc, "OUTPUT_DIR", str(tmp_path))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        class NeverCalledClient:
            def __init__(self, cfg):
                raise AssertionError("HyperSync must not be called on ambiguous recovery boundaries")

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", NeverCalledClient)

        # 1. 8-column CSV with early row-aligned offset -> MUST reject truncation!
        hdr8 = ",".join(uc.COLUMNS[:8]) + "\n"
        e1 = "2026-01-01 00:00:00,0xm,0,1,0xt,1,1,0xh1\n"
        e2 = "2026-01-01 00:00:01,0xm,0,2,0xt,1,2,0xh2\n"
        out_csv.write_text(hdr8 + e1 + e2)
        before8 = out_csv.read_bytes()
        cur_json.write_text(json.dumps({
            "last_block": uc.V2_GENESIS_BLOCK + 10,
            "csv_bytes": len((hdr8 + e1).encode()),
            "exchanges": list(uc.EXCHANGE_CONTRACTS),
        }))
        with pytest.raises(RuntimeError, match="Ambiguous recovery boundary in legacy 8-column CSV"):
            asyncio.run(uc._run())
        assert out_csv.read_bytes() == before8

        # 2. 8-column CSV without csv_bytes -> MUST reject ambiguous offset-less adoption!
        cur_json.write_text(json.dumps({
            "last_block": uc.V2_GENESIS_BLOCK + 10,
            "exchanges": list(uc.EXCHANGE_CONTRACTS),
        }))
        with pytest.raises(RuntimeError, match="Ambiguous recovery boundary in legacy 8-column CSV"):
            asyncio.run(uc._run())
        assert out_csv.read_bytes() == before8

        # 3. 10-column CSV with CTF block +8, +10 cursor (backfill pending for NegRisk/V3), offset after +5 -> REJECT!
        hdr10 = ",".join(uc.COLUMNS) + "\n"
        r5 = f"2026-01-01 00:00:00,0xm,0,1,0xt,1,1,0xh1,{uc.V2_GENESIS_BLOCK + 5},1\n"
        r8 = f"2026-01-01 00:00:01,0xm,0,2,0xt,1,2,0xh2,{uc.V2_GENESIS_BLOCK + 8},2\n"
        out_csv.write_text(hdr10 + r5 + r8)
        before10 = out_csv.read_bytes()
        cur_json.write_text(json.dumps({
            "last_block": uc.V2_GENESIS_BLOCK + 10,
            "csv_bytes": len((hdr10 + r5).encode()),
            "exchanges": [uc.CTF_EXCHANGE_V2],
        }))
        with pytest.raises(RuntimeError, match="falls inside committed data"):
            asyncio.run(uc._run())
        assert out_csv.read_bytes() == before10

    def test_codex_r9_p1_3_p1_4_p1_5_p2_1_offsetless_backfill_bounds_lagging_tail_and_overlap_dedup(self, tmp_path, monkeypatch):
        """Codex R9 P1-3, P1-4, P1-5 & P2-1:
        1) P1-3: Offsetless 10-col recovery with pending backfill MUST reject adopting existing rows >= bf_from.
        2) P1-4: Invalid backfill bounds (next_block > target_to+1 or oversized to_block >= last_block) MUST fail closed.
        3) P1-5: Lagging provider (start_block > safe_height) MUST still truncate uncommitted tail before early return.
        4) P2-1: Overlapping provider responses returning identical (blockNumber, logIndex) twice MUST commit it once."""
        import asyncio
        cur_json = tmp_path / "cursor_state.json"
        out_csv = tmp_path / "orderFilled.csv"
        monkeypatch.setattr(uc, "OUTPUT_DIR", str(tmp_path))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        class NeverCalledClient:
            def __init__(self, cfg):
                raise AssertionError("HyperSync must not be called on malformed/ambiguous state")

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", NeverCalledClient)

        hdr10 = ",".join(uc.COLUMNS) + "\n"
        r_dup = f"2026-01-01 00:00:00,0xm,0,1,0xt,1,1,0xh1,{uc.V2_GENESIS_BLOCK + 3},3\n"
        out_csv.write_text(hdr10 + r_dup)
        before_bytes = out_csv.read_bytes()

        # P1-3: Offsetless 10-col cursor with pending backfill starting at +1 (row at +3 >= +1) -> REJECT!
        for cur_p13 in (
            {
                "last_block": uc.V2_GENESIS_BLOCK + 10,
                "exchanges": [uc.CTF_EXCHANGE_V2],
                "backfill": {
                    "addresses": [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3],
                    "next_block": uc.V2_GENESIS_BLOCK + 1,
                    "to_block": uc.V2_GENESIS_BLOCK + 9,
                },
            },
            {
                "last_block": uc.V2_GENESIS_BLOCK + 10,
                "exchanges": [uc.CTF_EXCHANGE_V2],
            },
        ):
            cur_json.write_text(json.dumps(cur_p13))
            with pytest.raises(RuntimeError, match="Ambiguous offset-less recovery boundary"):
                asyncio.run(uc._run())
            assert out_csv.read_bytes() == before_bytes

        # P1-4: next_block > to_block + 1 OR oversized to_block >= last_block -> REJECT!
        for bad_bf in (
            {"addresses": [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3], "next_block": uc.V2_GENESIS_BLOCK + 15, "to_block": uc.V2_GENESIS_BLOCK + 9},
            {"addresses": [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3], "next_block": uc.V2_GENESIS_BLOCK + 5, "to_block": uc.V2_GENESIS_BLOCK + 12},
            {"addresses": [uc.NEGRISK_EXCHANGE_V2, uc.EXCHANGE_V3], "next_block": uc.V2_GENESIS_BLOCK + 8, "to_block": uc.V2_GENESIS_BLOCK + 5},
        ):
            cur_json.write_text(json.dumps({
                "last_block": uc.V2_GENESIS_BLOCK + 10,
                "csv_bytes": len(before_bytes),
                "exchanges": [uc.CTF_EXCHANGE_V2],
                "backfill": bad_bf,
            }))
            with pytest.raises(RuntimeError, match="invalid backfill bounds"):
                asyncio.run(uc._run())

        # P1-5: Lagging provider (start_block > safe_height) MUST truncate uncommitted tail before returning!
        r_comm = f"2026-01-01 00:00:00,0xm,0,1000000,0xt,1001,2000000,0xh1,{uc.V2_GENESIS_BLOCK + 5},1\n"
        r_uncomm = f"2026-01-01 00:00:01,0xm,0,8000000,0xt,1001,16000000,0xh2,{uc.V2_GENESIS_BLOCK + 10},2\n"
        out_csv.write_text(hdr10 + r_comm + r_uncomm)
        comm_bytes = len((hdr10 + r_comm).encode())
        cur_json.write_text(json.dumps({
            "last_block": uc.V2_GENESIS_BLOCK + 10,
            "csv_bytes": comm_bytes,
            "exchanges": list(uc.EXCHANGE_CONTRACTS),
        }))

        class LaggingHeightClient:
            def __init__(self, cfg):
                pass
            async def get_height(self):
                return uc.V2_GENESIS_BLOCK + 25  # safe_height = +5 < start_block (+10)
            async def stream(self, query, cfg):
                raise AssertionError("stream should not run when start_block > safe_height")

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", LaggingHeightClient)
        asyncio.run(uc._run())
        assert out_csv.stat().st_size == comm_bytes
        assert len(out_csv.read_text().strip().splitlines()) == 2  # uncommitted amount=8 truncated!

        # P2-1: Overlapping provider batches returning same (blockNumber, logIndex) twice -> commit ONCE!
        class FakeReceiver:
            def __init__(self, batches):
                self._batches = list(batches)
            async def recv(self):
                return self._batches.pop(0) if self._batches else None

        class OverlappingClient:
            def __init__(self, cfg):
                pass
            async def get_height(self):
                return uc.V2_GENESIS_BLOCK + 40  # safe_height = +20
            async def stream(self, query, cfg):
                bn1 = uc.V2_GENESIS_BLOCK + 12
                bn2 = uc.V2_GENESIS_BLOCK + 15
                log1 = _make_log(side=0, token_id=777, maker_amt=18_000_000, taker_amt=36_000_000, block_number=bn1, log_index=4)
                log2 = _make_log(side=0, token_id=777, maker_amt=9_000_000, taker_amt=18_000_000, block_number=bn2, log_index=5)
                b1 = types.SimpleNamespace(
                    next_block=bn1 + 1,
                    data=types.SimpleNamespace(blocks=[types.SimpleNamespace(number=bn1, timestamp=1_780_000_100)], logs=[log1]),
                )
                # Batch 2 overlaps bn1/log1 AND adds bn2/log2!
                b2 = types.SimpleNamespace(
                    next_block=uc.V2_GENESIS_BLOCK + 21,
                    data=types.SimpleNamespace(
                        blocks=[
                            types.SimpleNamespace(number=bn1, timestamp=1_780_000_100),
                            types.SimpleNamespace(number=bn2, timestamp=1_780_000_200),
                        ],
                        logs=[log1, log2],
                    ),
                )
                return FakeReceiver([b1, b2])

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", OverlappingClient)
        asyncio.run(uc._run())
        rows = [ln.split(",") for ln in out_csv.read_text().strip().splitlines()[1:]]
        assert [(int(r[8]), int(r[9])) for r in rows] == [
            (uc.V2_GENESIS_BLOCK + 5, 1),
            (uc.V2_GENESIS_BLOCK + 12, 4),
            (uc.V2_GENESIS_BLOCK + 15, 5),
        ]

    def test_codex_r10_casing_mismatch_low_watermark_interior_higher_block_and_bounded_dedup(self, tmp_path, monkeypatch):
        """Codex R10 findings in update_chain:
        1) Uppercase backfill.addresses matches case-insensitively and resumes from next_block (zero replay).
        2) Subset/unknown backfill.addresses fails closed instead of silently replaying from genesis.
        3) Offset-less CSV with higher interior block before a lower final row fails closed.
        4) Provider batch with next_block <= max(log.block_number) fails closed before writing; valid
           out-of-order batch with next_block > max_bn is written in ascending (blockNumber, logIndex) order.
        5) _stream_range prunes seen_log_rows to O(1) bounded sliding window across many batches."""
        import asyncio
        import csv as _csv
        import io as _io
        import sys as _sys

        cur_json = tmp_path / "cursor_state.json"
        out_csv = tmp_path / "orderFilled.csv"
        monkeypatch.setattr(uc, "OUTPUT_DIR", str(tmp_path))
        monkeypatch.setattr(uc, "OUTPUT_FILE", str(out_csv))
        monkeypatch.setattr(uc, "CURSOR_FILE", str(cur_json))
        monkeypatch.setenv("HYPERSYNC_API", "test-token")

        g = uc.V2_GENESIS_BLOCK
        hdr10 = ",".join(uc.COLUMNS) + "\n"
        r4 = f"2026-01-01 00:00:00,0xm,0,1000000,0xt,1001,2000000,0xh1,{g + 4},1\n"
        r5 = f"2026-01-01 00:00:01,0xm,0,2000000,0xt,1001,4000000,0xh2,{g + 5},3\n"
        r8 = f"2026-01-01 00:00:02,0xm,0,3000000,0xt,1001,6000000,0xh3,{g + 8},3\n"
        r55 = f"2026-01-01 00:00:03,0xm,0,4000000,0xt,1001,8000000,0xh4,{g + 55},7\n"

        # 1) Uppercase backfill.addresses must normalize and resume from g+6 (NOT g!)
        out_csv.write_text(hdr10 + r4 + r5)
        cur_json.write_text(json.dumps({
            "last_block": g + 50,
            "csv_bytes": out_csv.stat().st_size,
            "exchanges": [uc.CTF_EXCHANGE_V2],
            "backfill": {
                "addresses": [a.upper() for a in uc.EXCHANGE_CONTRACTS[1:]],
                "next_block": g + 6,
                "to_block": g + 49,
            },
        }))
        recorded = []

        class FakeReceiver:
            def __init__(self, batches):
                self._batches = list(batches)
            async def recv(self):
                return self._batches.pop(0) if self._batches else None

        class UpperClient:
            def __init__(self, cfg):
                pass
            async def get_height(self):
                return g + 73
            async def stream(self, query, cfg):
                recorded.append((query.from_block, query.to_block))
                return FakeReceiver([types.SimpleNamespace(
                    next_block=query.to_block,
                    data=types.SimpleNamespace(blocks=[], logs=[]),
                )])

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", UpperClient)
        asyncio.run(uc._run())
        assert recorded[0] == (g + 6, g + 50)
        assert recorded[1] == (g + 50, g + 54)

        # 2) Subset / unknown backfill.addresses -> fail closed BEFORE contacting HyperSync!
        class NeverCalledClient:
            def __init__(self, cfg):
                raise AssertionError("HyperSync must not be called")

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", NeverCalledClient)
        out_csv.write_text(hdr10 + r4 + r5)
        for bad_addrs in ([uc.EXCHANGE_CONTRACTS[1]], ["bad"]):
            cur_json.write_text(json.dumps({
                "last_block": g + 50,
                "csv_bytes": out_csv.stat().st_size,
                "exchanges": [uc.CTF_EXCHANGE_V2],
                "backfill": {"addresses": bad_addrs, "next_block": g + 6, "to_block": g + 49},
            }))
            with pytest.raises(RuntimeError, match="Malformed cursor"):
                asyncio.run(uc._run())

        # 3) Interior higher block before lower final row in offset-less CSV -> fail closed!
        out_csv.write_text(hdr10 + r4 + r8 + r5)
        cur_json.write_text(json.dumps({
            "last_block": g + 50,
            "exchanges": [uc.CTF_EXCHANGE_V2],
            "backfill": {"addresses": list(uc.EXCHANGE_CONTRACTS[1:]), "next_block": g + 6, "to_block": g + 49},
        }))
        with pytest.raises(RuntimeError, match="Ambiguous offset-less recovery boundary"):
            asyncio.run(uc._run())

        out_csv.write_text(hdr10 + r4 + r55 + r8)
        cur_json.write_text(json.dumps({
            "last_block": g + 50,
            "exchanges": list(uc.EXCHANGE_CONTRACTS),
        }))
        with pytest.raises(RuntimeError, match="uncommitted row"):
            asyncio.run(uc._run())

        # 4) Low-watermark provider batch (next_block <= max_log_bn) fails closed BEFORE writing;
        #    out-of-order batch with valid next_block > max_log_bn writes sorted ascending!
        for bad_next in (g + 50, g + 51, g + 52):
            out_csv.write_text(hdr10 + r4)
            before = out_csv.read_bytes()
            cur_json.write_text(json.dumps({
                "last_block": g + 50,
                "csv_bytes": len(before),
                "exchanges": list(uc.EXCHANGE_CONTRACTS),
            }))

            class LowWatermarkClient:
                def __init__(self, cfg):
                    pass
                async def get_height(self):
                    return g + 80
                async def stream(self, query, cfg):
                    l1 = _make_log(side=0, token_id=777, maker_amt=1_000_000, taker_amt=2_000_000, block_number=g + 52, log_index=7)
                    l2 = _make_log(side=0, token_id=777, maker_amt=2_000_000, taker_amt=4_000_000, block_number=g + 50, log_index=3)
                    return FakeReceiver([types.SimpleNamespace(
                        next_block=bad_next,
                        data=types.SimpleNamespace(
                            blocks=[
                                types.SimpleNamespace(number=g + 52, timestamp=1_780_000_002),
                                types.SimpleNamespace(number=g + 50, timestamp=1_780_000_000),
                            ],
                            logs=[l1, l2],
                        ),
                    )])

            monkeypatch.setattr(uc.hypersync, "HypersyncClient", LowWatermarkClient)
            with pytest.raises(RuntimeError, match="non-advancing next_block"):
                asyncio.run(uc._run())
            assert out_csv.read_bytes() == before

        # Valid next_block = g + 53 with out-of-order logs [g+52, g+50] -> sorted [(g+50, 3), (g+52, 7)]!
        class OutOfOrderValidClient:
            def __init__(self, cfg):
                pass
            async def get_height(self):
                return g + 73
            async def stream(self, query, cfg):
                l1 = _make_log(side=0, token_id=777, maker_amt=1_000_000, taker_amt=2_000_000, block_number=g + 52, log_index=7)
                l2 = _make_log(side=0, token_id=777, maker_amt=2_000_000, taker_amt=4_000_000, block_number=g + 50, log_index=3)
                return FakeReceiver([types.SimpleNamespace(
                    next_block=g + 53,
                    data=types.SimpleNamespace(
                        blocks=[
                            types.SimpleNamespace(number=g + 52, timestamp=1_780_000_002),
                            types.SimpleNamespace(number=g + 50, timestamp=1_780_000_000),
                        ],
                        logs=[l1, l2],
                    ),
                )])

        monkeypatch.setattr(uc.hypersync, "HypersyncClient", OutOfOrderValidClient)
        asyncio.run(uc._run())
        rows_after = [ln.split(",") for ln in out_csv.read_text().strip().splitlines()[1:]]
        assert [(int(r[8]), int(r[9])) for r in rows_after] == [(g + 4, 1), (g + 50, 3), (g + 52, 7)]

        # 5) Bounded seen_log_rows memory across 20 batches of 200 rows each
        seen_sizes = []

        class ManyBatchClient:
            async def stream(self, query, cfg):
                idx = {"i": 0}
                async def recv():
                    if idx["i"] >= 20:
                        return None
                    n = idx["i"]
                    idx["i"] += 1
                    blks = [types.SimpleNamespace(number=g + 200 * n + j, timestamp=1_780_000_000 + j) for j in range(200)]
                    lgs = [_make_log(side=0, token_id=777, maker_amt=1, taker_amt=2, block_number=g + 200 * n + j, log_index=1) for j in range(200)]
                    return types.SimpleNamespace(
                        next_block=g + 200 * (n + 1),
                        data=types.SimpleNamespace(blocks=blks, logs=lgs),
                    )
                return types.SimpleNamespace(recv=recv)

        class NullWriter:
            def writerows(self, rows):
                pass

        def on_commit(nb, sz):
            seen_sizes.append(len(_sys._getframe(1).f_locals["seen_log_rows"]))

        sink = tmp_path / "sink.csv"
        with open(sink, "wb") as out_fh:
            asyncio.run(uc._stream_range(
                ManyBatchClient(), NullWriter(), out_fh,
                from_block=g, to_block=g + 3999, addresses=uc.EXCHANGE_CONTRACTS,
                on_commit=on_commit,
            ))
        assert len(seen_sizes) == 20
        assert max(seen_sizes) <= uc._OVERLAP_DEDUP_BLOCKS + 1



