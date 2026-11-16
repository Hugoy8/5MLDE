import json
from pathlib import Path

import httpx
import pandas as pd
import pytest

from src import acquisition as data
from src.config import load_config
from src.data_validation import validate_frame
from tests.conftest import make_hours


@pytest.fixture
def config(config_file):
    config = load_config(config_file)
    raw = data.paths(config)["raw"]
    raw.parent.mkdir(parents=True)
    make_hours(["2011-01", "2011-02", "2011-03", "2012-11"]).to_csv(raw, index=False)
    return config


def test_replay_delivers_months_in_order_and_skips_reserved_months(config):
    first = data.replay(config, 2)
    second = data.replay(config, 5)
    assert [p.name for p in first] == ["hour-2011-01.csv", "hour-2011-02.csv"]
    assert [p.name for p in second] == ["hour-2011-03.csv"], "2012-11 est réservé au corpus"
    assert data.replay(config, 1) == []


def test_replayed_batch_is_an_exact_copy_of_source_lines(config):
    batch = data.replay(config, 1)[0]
    source = data.paths(config)["raw"].read_text().splitlines()
    assert batch.read_text().splitlines() == source[: len(batch.read_text().splitlines())]


def test_injected_batch_is_rejected_and_does_not_consume_the_month(config):
    corrupt = data.inject_bad_batch(config)
    report = validate_frame(pd.read_csv(corrupt), corrupt.name)
    assert not report["success"]
    assert {f["column"] for f in report["failures"]} >= {"hum", "cnt"}
    assert data.replay(config, 1)[0].name == "hour-2011-01.csv"


def test_download_refuses_an_archive_with_unexpected_fingerprint(config, monkeypatch):
    manifest = Path(config["data"]["manifest"])
    manifest.write_text(json.dumps({"zip_sha256": "0" * 64}))
    request = httpx.Request("GET", config["data"]["url"])
    monkeypatch.setattr(
        data.httpx, "get", lambda *a, **k: httpx.Response(200, content=b"zip", request=request)
    )
    with pytest.raises(data.DataIntegrityError, match="archive UCI"):
        data.download(config)
    assert not data.paths(config)["zip"].exists(), "une archive non vérifiée n'est jamais conservée"
