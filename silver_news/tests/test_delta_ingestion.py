import json
import os
import sys
from pathlib import Path

import pytest


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SRC_PATH = PROJECT_ROOT / "silver_news" / "src"
sys.path.insert(0, str(SRC_PATH))

os.environ["FINTEL_NEWS_BRONZE_FORMAT"] = "delta"

import read_bronze
import run_silver_pipeline


class _FakeHistory:
    def __init__(self, version):
        self.version = version

    def select(self, _column):
        return self

    def first(self):
        return {"version": self.version}


class _FakeDeltaTable:
    latest_version = 0

    @classmethod
    def forPath(cls, _spark, _path):
        return cls

    @classmethod
    def history(cls, _limit):
        return _FakeHistory(cls.latest_version)


class _FakeHistoryProvider:
    def __init__(self, version):
        self.version = version

    def history(self, _limit):
        return _FakeHistory(self.version)


class _FakeDeltaFrame:
    def __init__(self, rows):
        self.rows = rows

    def exceptAll(self, prior):
        prior_rows = set(prior.rows)
        return _FakeDeltaFrame([row for row in self.rows if row not in prior_rows])


class _FakeDeltaReader:
    def __init__(self, frames):
        self.frames = frames
        self.version = None

    def format(self, _name):
        return self

    def option(self, name, value):
        if name == "versionAsOf":
            self.version = value
        return self

    def load(self, _path):
        return self.frames[self.version]


class _FakeSpark:
    def __init__(self, frames):
        self.read = _FakeDeltaReader(frames)


def _configure_delta_discovery(monkeypatch, tmp_path, latest_version, processed_version=-1):
    bronze_path = tmp_path / "news_delta"
    bronze_path.mkdir()
    state_path = tmp_path / "news_bronze_delta_version.json"
    if processed_version >= 0:
        state_path.write_text(
            json.dumps({"last_committed_version": processed_version}),
            encoding="utf-8",
        )

    monkeypatch.setattr(read_bronze, "USE_DELTA_BRONZE", True)
    monkeypatch.setattr(read_bronze, "BRONZE_DELTA_PATH", bronze_path)
    monkeypatch.setattr(read_bronze, "DELTA_VERSION_STATE", state_path)

    from delta.tables import DeltaTable
    monkeypatch.setattr(
        DeltaTable,
        "forPath",
        classmethod(lambda cls, _spark, _path: _FakeHistoryProvider(latest_version)),
    )
    monkeypatch.setattr(DeltaTable, "history", classmethod(lambda cls, _limit: _FakeHistory(latest_version)))

    return state_path


def test_new_delta_commit_is_detected(monkeypatch, tmp_path):
    _configure_delta_discovery(monkeypatch, tmp_path, latest_version=2, processed_version=1)

    pending = read_bronze.discover_new_files(object())

    assert [Path(file).name for file in pending] == ["delta_version_2"]


def test_same_delta_commit_is_not_repeated(monkeypatch, tmp_path):
    _configure_delta_discovery(monkeypatch, tmp_path, latest_version=2, processed_version=2)

    pending = read_bronze.discover_new_files(object())

    assert pending == []


def test_empty_delta_commit_is_still_detected(monkeypatch, tmp_path):
    _configure_delta_discovery(monkeypatch, tmp_path, latest_version=3, processed_version=2)

    pending = read_bronze.discover_new_files(object())

    assert [Path(file).name for file in pending] == ["delta_version_3"]


def test_restart_recovery_does_not_repeat_committed_delta(monkeypatch, tmp_path):
    state_path = _configure_delta_discovery(monkeypatch, tmp_path, latest_version=2, processed_version=-1)
    monkeypatch.setattr(run_silver_pipeline, "DELTA_VERSION_STATE", state_path)
    monkeypatch.setenv("FINTEL_NEWS_BRONZE_FORMAT", "delta")

    run_silver_pipeline.update_delta_version_checkpoint([Path("delta_version_2")])

    pending_after_restart = read_bronze.discover_new_files(object())

    assert pending_after_restart == []
    assert json.loads(state_path.read_text(encoding="utf-8"))["last_committed_version"] == 2


def test_incremental_delta_snapshot_diffing(monkeypatch, tmp_path):
    state_path = _configure_delta_discovery(monkeypatch, tmp_path, latest_version=3, processed_version=2)

    spark = _FakeSpark({
        2: _FakeDeltaFrame(["article-1", "article-2"]),
        3: _FakeDeltaFrame(["article-1", "article-2", "article-3"]),
    })

    result = read_bronze.read_delta_commit(spark, Path("delta_version_3"))

    assert result.rows == ["article-3"]


def test_empty_commit_produces_no_dataframe_rows(monkeypatch, tmp_path):
    state_path = _configure_delta_discovery(monkeypatch, tmp_path, latest_version=4, processed_version=3)

    shared_rows = ["article-1", "article-2"]
    spark = _FakeSpark({
        3: _FakeDeltaFrame(shared_rows),
        4: _FakeDeltaFrame(shared_rows),
    })

    result = read_bronze.read_delta_commit(spark, Path("delta_version_4"))

    assert result.rows == []
