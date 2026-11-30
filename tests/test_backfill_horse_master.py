"""scripts/backfill_horse_master.py のテスト（Issue #478）"""

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import backfill_horse_master as bhm  # noqa: E402


def _blob(name: str, content: str) -> MagicMock:
    b = MagicMock()
    b.name = name
    b.download_as_bytes.return_value = content.encode("utf-8")
    return b


class TestIterUkcFiles:
    def test_local_files_sorted_by_date_and_non_ukc_ignored(self, tmp_path):
        (tmp_path / "UKC240106.csv").write_text("b", encoding="utf-8")
        (tmp_path / "UKC160105.csv").write_text("a", encoding="utf-8")
        (tmp_path / "UKC160105.zip").write_text("x", encoding="utf-8")
        (tmp_path / "BAA160105.csv").write_text("x", encoding="utf-8")

        result = list(bhm.iter_ukc_files(tmp_path, None))

        assert result == [("UKC160105.csv", "a"), ("UKC240106.csv", "b")]

    def test_gcs_overrides_local_with_same_name(self, tmp_path):
        (tmp_path / "UKC160105.csv").write_text("local", encoding="utf-8")
        client = MagicMock()
        client.list_blobs.return_value = [
            _blob("Jrdb/UKC160105.csv", "gcs"),
            _blob("Jrdb/UKC261129.csv", "new"),
            _blob("Jrdb/SEC261129.csv", "x"),
        ]
        with patch.object(bhm.storage, "Client", return_value=client):
            result = list(bhm.iter_ukc_files(tmp_path, "gs://bucket/Jrdb/"))

        client.list_blobs.assert_called_once_with("bucket", prefix="Jrdb/")
        assert result == [("UKC160105.csv", "gcs"), ("UKC261129.csv", "new")]

    def test_missing_local_dir_is_ignored(self, tmp_path):
        assert list(bhm.iter_ukc_files(tmp_path / "none", None)) == []


class TestCollectLatest:
    def test_later_file_wins_and_invalid_records_skipped(self):
        parsed = {
            "old": [{"horse_id": "A", "owner_name": "old"}, {"horse_id": "B", "owner_name": "b"}, None],
            "new": [{"horse_id": "A", "owner_name": "new"}, {"horse_id": "", "owner_name": "x"}],
        }
        with patch.object(bhm.JRDBParser, "parse_file", side_effect=lambda c, t: parsed[c]):
            latest = bhm.collect_latest([("UKC160105.csv", "old"), ("UKC170105.csv", "new")])

        assert set(latest) == {"A", "B"}
        assert latest["A"]["owner_name"] == "new"


class TestSelectMissing:
    def test_only_missing_horses_sorted(self):
        latest = {"C": {"horse_id": "C"}, "A": {"horse_id": "A"}, "B": {"horse_id": "B"}}

        rows = bhm.select_missing(latest, {"B"})

        assert [r["horse_id"] for r in rows] == ["A", "C"]


class TestBuildMergeQuery:
    def test_insert_only(self):
        q = bhm.build_merge_query("p.raw.horse_master", "p.raw._stg", ["horse_id", "sire_name"])

        assert "ON T.horse_id = S.horse_id" in q
        assert "WHEN NOT MATCHED THEN" in q
        assert "INSERT (horse_id, sire_name) VALUES (S.horse_id, S.sire_name)" in q
        # 既存の行（2024年以降の新しい UKC 由来）は更新しない
        assert "MATCHED THEN\n  UPDATE" not in q
        assert "WHEN MATCHED" not in q


class TestParseUkcFromRealFile:
    def test_real_ukc_file_parses_pedigree(self):
        """取得済みの UKC を本番パーサーで読めること（ファイルがない環境ではスキップ）"""
        f = bhm.DEFAULT_LOCAL_DIR / "UKC160105.csv"
        if not f.exists():
            import pytest

            pytest.skip("downloaded_files/Jrdb/UKC160105.csv がない")
        latest = bhm.collect_latest([(f.name, f.read_bytes().decode("utf-8", errors="replace"))])
        assert latest
        rec = next(iter(latest.values()))
        assert len(rec["horse_id"]) == 8
        assert rec["sire_name"]
