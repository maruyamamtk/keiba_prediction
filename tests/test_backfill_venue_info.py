"""scripts/backfill_venue_info.py のテスト（Issue #495）"""

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import backfill_venue_info as bvi  # noqa: E402

# KAA250607.csv の実データ（東京・阪神、データ区分4＝前日）
TOKYO = "052531202506071土東京11 221-281 0 0 0 0 1 222-104     "
HANSHIN = "092531202506072土阪神11 111-29-10 0 0 0 1 222-2 4     "


def _with_category(line: str, category: str) -> str:
    return line[:45] + category + line[46:]


def _blob(name: str, content: str) -> MagicMock:
    b = MagicMock()
    b.name = name
    b.download_as_bytes.return_value = content.encode("utf-8")
    return b


class TestIterKaaFiles:
    def test_reads_all_dirs_and_ignores_non_kaa(self, tmp_path):
        a, b = tmp_path / "Jrdb", tmp_path / "Kaa"
        a.mkdir()
        (b / "2025").mkdir(parents=True)
        (a / "KAA250607.csv").write_text("jrdb", encoding="utf-8")
        (a / "BAA250607.csv").write_text("x", encoding="utf-8")
        (a / "KAA250607.zip").write_text("x", encoding="utf-8")
        (b / "2025" / "KAA250607.csv").write_text("kaa", encoding="utf-8")

        result = list(bvi.iter_kaa_files([a, b, tmp_path / "none"], []))

        assert [c for _, c in result] == ["jrdb", "kaa"]

    def test_reads_gcs(self, tmp_path):
        client = MagicMock()
        client.list_blobs.return_value = [_blob("Kaa/KAA250607.csv", "gcs"), _blob("Kaa/SEC250607.csv", "x")]
        with patch.object(bvi.storage, "Client", return_value=client):
            result = list(bvi.iter_kaa_files([], ["gs://bucket/Kaa/"]))

        client.list_blobs.assert_called_once_with("bucket", prefix="Kaa/")
        assert result == [("gs://bucket/Kaa/KAA250607.csv", "gcs")]


class TestCollectRecords:
    def test_same_content_in_two_files_is_one_record(self):
        records, conflicts = bvi.collect_records([("a", f"{TOKYO}\r\n{HANSHIN}\r\n"), ("b", f"{TOKYO}\r\n")])

        assert set(records) == {("052531", "2025-06-07", 4), ("092531", "2025-06-07", 4)}
        assert records[("052531", "2025-06-07", 4)]["dirt_bias"] == -10
        assert conflicts == set()

    def test_different_content_is_conflict(self):
        changed = TOKYO[:42] + "-12" + TOKYO[45:]  # dirt_bias を変える

        _, conflicts = bvi.collect_records([("a", TOKYO), ("b", changed)])

        assert conflicts == {("052531", "2025-06-07", 4)}

    def test_categories_are_kept_separately(self):
        records, _ = bvi.collect_records([("a", TOKYO), ("b", _with_category(TOKYO, "1"))])

        assert set(records) == {("052531", "2025-06-07", 4), ("052531", "2025-06-07", 1)}


    def test_postponed_day_is_separate_record(self):
        # 順延（例: 2020-03-29→31 の中山）は開催IDが同じで開催日が違う KAA が出る
        postponed = TOKYO[:6] + "20250610" + TOKYO[14:]

        records, conflicts = bvi.collect_records([("a", TOKYO), ("b", postponed)])

        assert set(records) == {("052531", "2025-06-07", 4), ("052531", "2025-06-10", 4)}
        assert conflicts == set()


class TestSelectMissing:
    def _records(self, *lines):
        return bvi.collect_records([("a", "\n".join(lines))])

    def test_only_days_absent_from_venue_info(self):
        records, conflicts = self._records(TOKYO, HANSHIN)

        rows = bvi.select_missing(records, conflicts, {("05", "2025-06-07")})

        assert [r["venue_id"] for r in rows] == ["092531"]

    def test_existing_day_with_other_category_is_not_added(self):
        # venue_info に区分1の行しかなくても、その開催日は既にあるので足さない
        records, conflicts = self._records(TOKYO)

        assert bvi.select_missing(records, conflicts, {("05", "2025-06-07")}) == []

    def test_only_day_before_category(self):
        records, conflicts = self._records(_with_category(TOKYO, "1"), HANSHIN)

        rows = bvi.select_missing(records, conflicts, set())

        assert [(r["venue_id"], r["data_category"]) for r in rows] == [("092531", 4)]

    def test_conflicts_are_excluded(self):
        records, _ = self._records(TOKYO, HANSHIN)

        rows = bvi.select_missing(records, {("052531", "2025-06-07", 4)}, set())

        assert [r["venue_id"] for r in rows] == ["092531"]

    def test_sorted_by_date_then_venue(self):
        later = "052532" + "20250608" + TOKYO[14:]  # 2日目
        records, conflicts = self._records(later, HANSHIN, TOKYO)

        rows = bvi.select_missing(records, conflicts, set())

        assert [(r["race_date"], r["venue_code"]) for r in rows] == [
            ("2025-06-07", "05"),
            ("2025-06-07", "09"),
            ("2025-06-08", "05"),
        ]


class TestBuildMergeQuery:
    def test_inserts_only_when_day_absent(self):
        q = bvi.build_merge_query("p.raw.venue_info", "p.raw._stg", ["venue_id", "venue_code", "race_date"])

        assert "ON T.venue_code = S.venue_code AND T.race_date = S.race_date" in q
        assert "WHEN NOT MATCHED THEN" in q
        assert "INSERT (venue_id, venue_code, race_date) VALUES (S.venue_id, S.venue_code, S.race_date)" in q
        assert "UPDATE" not in q and "DELETE" not in q


class TestMain:
    def test_dry_run_does_not_write(self, tmp_path):
        (tmp_path / "KAA250607.csv").write_text(f"{TOKYO}\r\n{HANSHIN}\r\n", encoding="utf-8")
        client = MagicMock()
        existing = MagicMock(venue_code="05", race_date="2025-06-07")
        client.query.return_value.result.side_effect = [[], [existing], []]
        with patch.object(bvi.bigquery, "Client", return_value=client):
            rc = bvi.main(["--project-id", "p", "--local-dir", str(tmp_path), "--gcs-prefix", "", "--dry-run"])

        assert rc == 0
        client.load_table_from_json.assert_not_called()
        client.copy_table.assert_not_called()

    def test_run_backs_up_loads_and_merges(self, tmp_path):
        (tmp_path / "KAA250607.csv").write_text(f"{TOKYO}\r\n{HANSHIN}\r\n", encoding="utf-8")
        client = MagicMock()
        schema = [
            bvi.bigquery.SchemaField(n, t)
            for n, t in (("venue_id", "STRING"), ("venue_code", "STRING"), ("race_date", "DATE"), ("data_category", "INTEGER"))
        ]

        def get_table(ref):
            if ref.endswith(bvi.BACKUP_SUFFIX):
                raise bvi.NotFound("no backup")
            return MagicMock(schema=schema)

        client.get_table.side_effect = get_table
        client.query.return_value.result.side_effect = [[], [], None, []]
        with patch.object(bvi.bigquery, "Client", return_value=client):
            rc = bvi.main(["--project-id", "p", "--local-dir", str(tmp_path), "--gcs-prefix", ""])

        assert rc == 0
        client.copy_table.assert_called_once_with("p.raw.venue_info", "p.raw.venue_info_backup_issue495")
        loaded = client.load_table_from_json.call_args.args[0]
        assert loaded == [
            {"venue_id": "052531", "venue_code": "05", "race_date": "2025-06-07", "data_category": 4},
            {"venue_id": "092531", "venue_code": "09", "race_date": "2025-06-07", "data_category": 4},
        ]
        merge_sql = client.query.call_args_list[2].args[0]
        assert merge_sql.startswith("MERGE `p.raw.venue_info` T")
        client.delete_table.assert_called_once_with("p.raw._venue_info_backfill_issue495", not_found_ok=True)
