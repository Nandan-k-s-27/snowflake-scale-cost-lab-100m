import json
from pathlib import Path

import pytest

from lab import cli
from lab.dataset_builder import build_small_files_vs_compacted


def test_publish_reuse_and_corruption(tmp_path):
    root = tmp_path / "analyst's runs"
    options = dict(total_rows=1003, small_files=7, compacted_files=2, output_dir=root)
    first = cli.run_lab(**options, cleanup_small_files=False)
    original = Path(first["run_dir"])
    manifest = json.loads((original / "results.json").read_text(encoding="utf8"))
    assert len(manifest["rows"]) == 11
    assert manifest["files"] == cli._checksums(original / "data")
    second = cli.run_lab(**options, skip_build=True)
    assert second["source_run"] == original.name
    assert second["meta"]["build_compaction"]["reused_existing"]
    latest = Path(second["run_dir"])
    assert not (latest / "data/small_files").exists()
    assert len(list((original / "data/small_files").glob("*.parquet"))) == 7
    third = cli.run_lab(**options, skip_build=True)
    assert third["meta"]["build_clustering"]["reused_existing"]
    assert not third["meta"]["build_compaction"].get("reused_existing")
    (Path(third["run_dir"]) / "data/dim_tenants.parquet").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="integrity"):
        cli.run_lab(**options, skip_build=True)
    assert len(list(root.iterdir())) == 3


def test_failed_run_is_private(tmp_path, monkeypatch):
    def fail(data_dir, **kwargs):
        data_dir.mkdir()
        raise OSError("disk full")

    monkeypatch.setattr(cli, "build_unclustered_and_clustered", fail)
    with pytest.raises(OSError, match="disk full"):
        cli.run_lab(output_dir=tmp_path)
    assert not list(tmp_path.iterdir())


def test_existing_files_preserved(tmp_path):
    folder = tmp_path / "small_files"
    folder.mkdir()
    sentinel = folder / "keep.txt"
    sentinel.write_text("mine")
    with pytest.raises(FileExistsError):
        build_small_files_vs_compacted(tmp_path, 12, 4, 2)
    assert sentinel.read_text() == "mine"


def test_sql_is_non_replacing():
    for path in (Path(__file__).parents[1] / "snowflake/sql").glob("*.sql"):
        sql = path.read_text(encoding="utf8").upper()
        assert "USE ROLE ACCOUNTADMIN" not in sql
        assert "CREATE OR REPLACE" not in sql
        assert "STATEMENT_TIMEOUT_IN_SECONDS = 3600" in sql
