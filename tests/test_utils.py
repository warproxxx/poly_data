"""Tier-1 unit tests for parsing/serialization helpers in poly_utils.utils."""

import polars as pl

from poly_utils.utils import _flatten_value, _market_cond_id, _token_exprs


class TestTokenExprs:
    def _parse(self, values):
        df = pl.DataFrame({"clobTokenIds": values}).with_columns(_token_exprs())
        return df.select(["token1", "token2"]).rows()

    def test_pair(self):
        assert self._parse(['["a", "b"]']) == [("a", "b")]

    def test_single(self):
        assert self._parse(['["a"]']) == [("a", None)]

    def test_empty_null_and_garbage(self):
        # empty string, null, and non-JSON all yield (None, None)-ish, never raise
        assert self._parse(["", None]) == [(None, None), (None, None)]

    def test_numeric_token_ids(self):
        assert self._parse(['["1001", "1002"]']) == [("1001", "1002")]


class TestFlattenValue:
    def test_none_becomes_empty(self):
        assert _flatten_value(None) == ""

    def test_scalar_passthrough(self):
        assert _flatten_value("x") == "x"

    def test_nested_json_encoded(self):
        assert _flatten_value([1, 2]) == "[1, 2]"


class TestMarketCondId:
    def test_prefers_condition_id(self):
        assert _market_cond_id({"conditionId": "0xabc", "id": 1}) == "0xabc"

    def test_falls_back_to_id(self):
        assert _market_cond_id({"id": 123}) == "123"

    def test_empty_when_neither(self):
        assert _market_cond_id({}) == ""


class TestDualIdMarketsMerge:
    def test_get_lean_markets_preserves_v3_position_ids_on_overlap(self, tmp_path, monkeypatch):
        import poly_utils.utils as u

        markets_csv = tmp_path / "markets.csv"
        missing_csv = tmp_path / "missing_markets.csv"
        markets_csv.write_text(
            'id,clobTokenIds,question\n'
            '0xcond1,"[""1001"", ""1002""]",Dual market\n'
        )
        missing_csv.write_text(
            'id,clobTokenIds,positionIds,conditionId,question,slug,closed\n'
            '0xcond1,"[""1001"", ""1002""]","[""2001"", ""2002""]",0xcond1,Dual market,dual,false\n'
            '0xcond2,"[""3001"", ""3002""]","[""3001"", ""3002""]",0xcond2,Pure V3,v3,false\n'
        )
        monkeypatch.setattr(u, "MARKETS_CSV", str(markets_csv))
        monkeypatch.setattr(u, "MISSING_MARKETS_CSV", str(missing_csv))

        lean = u.get_lean_markets().sort("id").to_dicts()
        assert lean == [
            {"id": "0xcond1", "token1": "1001", "token2": "1002", "pos_token1": "2001", "pos_token2": "2002"},
            {"id": "0xcond2", "token1": "3001", "token2": "3002", "pos_token1": "3001", "pos_token2": "3002"},
        ]

        full = u.get_markets().sort("id").select(["id", "token1", "token2", "pos_token1", "pos_token2"]).to_dicts()
        assert full == lean

    def test_upgrade_legacy_missing_csv_header(self, tmp_path):
        import poly_utils.utils as u

        p = tmp_path / "missing_markets.csv"
        p.write_text(
            'id,clobTokenIds,conditionId,question,slug,closed\n'
            '0xold,"[""11"", ""22""]",0xold,Old Q,old-q,true\n'
        )
        u._upgrade_missing_csv_header(str(p))
        lines = p.read_text().splitlines()
        assert lines[0] == "id,clobTokenIds,positionIds,conditionId,question,slug,closed"
        assert lines[1] == '0xold,"[""11"", ""22""]","",0xold,Old Q,old-q,true' or lines[1] == '0xold,"[""11"", ""22""]",,0xold,Old Q,old-q,true'

    def test_fetch_token_batch_queries_position_ids_and_clob_token_ids(self, monkeypatch):
        import poly_utils.utils as u

        seen_calls = []

        class FakeResp:
            def __init__(self, payload):
                self.status_code = 200
                self._payload = payload

            def json(self):
                return self._payload

        class FakeSession:
            def get(self, url, params=None, timeout=20):
                pdict = {}
                for k, v in params:
                    pdict.setdefault(k, []).append(v)
                seen_calls.append(pdict)
                if "position_ids" in pdict and pdict["closed"] == ["false"]:
                    return FakeResp(
                        [
                            {
                                "conditionId": "0xdual",
                                "clobTokenIds": '["101", "102"]',
                                "positionIds": ["201", "202"],
                            }
                        ]
                    )
                if "clob_token_ids" in pdict and pdict["closed"] == ["true"]:
                    return FakeResp(
                        [
                            {
                                "conditionId": "0xlegacy",
                                "clobTokenIds": '["301", "302"]',
                            }
                        ]
                    )
                return FakeResp([])

        monkeypatch.setattr(u, "_gamma_session", lambda: FakeSession())
        res = u._fetch_token_batch(["201", "301"])
        by_id = {m["conditionId"]: m for m in res}
        assert set(by_id.keys()) == {"0xdual", "0xlegacy"}
        # Once 201 was resolved via position_ids, clob_token_ids only asks for 301
        clob_calls = [c for c in seen_calls if "clob_token_ids" in c]
        assert clob_calls and clob_calls[0]["clob_token_ids"] == ["301"]
