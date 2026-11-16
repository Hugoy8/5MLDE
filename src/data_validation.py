"""Validation des données avec Great Expectations (GX Core 1.x), avant tout prétraitement.

Un lot non conforme est mis en quarantaine et l'entraînement n'a pas lieu.
"""

from __future__ import annotations

import json
import logging
import pathlib
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import great_expectations as gx
import pandas as pd
from great_expectations.data_context.types.base import ProgressBarsConfig

logging.getLogger("great_expectations").setLevel(logging.WARNING)

COLUMNS = [
    "instant",
    "dteday",
    "season",
    "yr",
    "mnth",
    "hr",
    "holiday",
    "weekday",
    "workingday",
    "weathersit",
    "temp",
    "atemp",
    "hum",
    "windspeed",
    "casual",
    "registered",
    "cnt",
]
RANGES = {
    "season": (1, 4),
    "yr": (0, 1),
    "mnth": (1, 12),
    "hr": (0, 23),
    "weekday": (0, 6),
    "weathersit": (1, 4),
    "temp": (0, 1),
    "atemp": (0, 1),
    "hum": (0, 1),
    "windspeed": (0, 1),
}
FLAGS = ["holiday", "workingday"]
COUNTS = ["casual", "registered", "cnt"]
MAX_ROWS_PER_BATCH = 31 * 24


class ValidationError(RuntimeError):
    """Une expectation bloquante a échoué : le pipeline doit s'arrêter."""

    def __init__(self, message: str, report: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.report = report or {}


def _suite(max_rows: int | None) -> gx.ExpectationSuite:
    e = gx.expectations
    suite = gx.ExpectationSuite(name=f"bike-hourly-{uuid4().hex[:8]}")
    suite.add_expectation(e.ExpectTableColumnsToMatchSet(column_set=COLUMNS, exact_match=True))
    suite.add_expectation(e.ExpectTableRowCountToBeBetween(min_value=1, max_value=max_rows))
    for column in COLUMNS:
        suite.add_expectation(e.ExpectColumnValuesToNotBeNull(column=column))
    suite.add_expectation(e.ExpectColumnValuesToBeUnique(column="instant"))
    suite.add_expectation(e.ExpectCompoundColumnsToBeUnique(column_list=["dteday", "hr"]))
    suite.add_expectation(e.ExpectColumnValuesToMatchRegex(column="dteday", regex=r"^\d{4}-\d{2}-\d{2}$"))
    for column, (low, high) in RANGES.items():
        suite.add_expectation(e.ExpectColumnValuesToBeBetween(column=column, min_value=low, max_value=high))
    for column in FLAGS:
        suite.add_expectation(e.ExpectColumnValuesToBeInSet(column=column, value_set=[0, 1]))
    for column in COUNTS:
        suite.add_expectation(e.ExpectColumnValuesToBeBetween(column=column, min_value=0))
    return suite


def _business_rules(frame: pd.DataFrame, known_keys: set[tuple[str, int]]) -> list[dict[str, Any]]:
    """Règles inter-colonnes et inter-lots qu'une expectation unitaire n'exprime pas."""
    if not set(COLUMNS) <= set(frame.columns):
        return []
    failures = []

    def fail(rule: str, mask: pd.Series) -> None:
        if mask.any():
            failures.append(
                {
                    "expectation": rule,
                    "column": None,
                    "unexpected_count": int(mask.sum()),
                    "examples": frame.loc[mask, ["dteday", "hr"]].head(3).to_dict("records"),
                }
            )

    counts = frame[COUNTS].apply(pd.to_numeric, errors="coerce")
    fail("cnt = casual + registered", counts["cnt"] != counts["casual"] + counts["registered"])
    dates = pd.to_datetime(frame["dteday"], errors="coerce", format="%Y-%m-%d")
    fail("mnth cohérent avec dteday", dates.dt.month != pd.to_numeric(frame["mnth"], errors="coerce"))
    fail("yr cohérent avec dteday", dates.dt.year - 2011 != pd.to_numeric(frame["yr"], errors="coerce"))
    working = (frame["holiday"] == 0) & ~frame["weekday"].isin([0, 6])
    fail("workingday cohérent avec holiday et weekday", working.astype(int) != frame["workingday"])
    if known_keys:
        keys = pd.Series(list(zip(frame["dteday"].astype(str), frame["hr"], strict=True)), index=frame.index)
        fail("heure déjà intégrée par un lot précédent", keys.isin(known_keys))
    return failures


def validate_frame(
    frame: pd.DataFrame,
    name: str,
    max_rows: int | None = MAX_ROWS_PER_BATCH,
    known_keys: set[tuple[str, int]] | None = None,
) -> dict[str, Any]:
    """Exécuter le contrat sur un DataFrame et retourner un rapport sérialisable."""
    context = gx.get_context(mode="ephemeral")
    context.variables.progress_bars = ProgressBarsConfig(globally=False)
    suite = context.suites.add(_suite(max_rows))
    batch = (
        context.data_sources.add_pandas(f"src-{suite.name}")
        .add_dataframe_asset(f"asset-{suite.name}")
        .add_batch_definition_whole_dataframe(f"batch-{suite.name}")
    )
    result = batch.get_batch(batch_parameters={"dataframe": frame}).validate(suite)

    failures = []
    for check in result.describe_dict()["expectations"]:
        if not check["success"]:
            details = check.get("result") or {}
            failures.append(
                {
                    "expectation": check["expectation_type"],
                    "column": check["kwargs"].get("column"),
                    "unexpected_count": details.get("unexpected_count"),
                    "examples": [str(v) for v in (details.get("partial_unexpected_list") or [])[:3]],
                }
            )
    failures += _business_rules(frame, known_keys or set())
    statistics = result.describe_dict()["statistics"]
    return {
        "name": name,
        "checked_at": datetime.now(UTC).isoformat(),
        "rows": int(len(frame)),
        "success": not failures,
        "gx_expectations": statistics["evaluated_expectations"],
        "failures": failures,
    }


def summarize(report: dict[str, Any]) -> str:
    """Résumé lisible des contrôles en échec, pour l'erreur, l'alerte et les journaux."""
    return " ; ".join(
        f"{f['expectation']}({f['column'] or ''}) x{f['unexpected_count']}" for f in report["failures"]
    )


def write_report(report: dict[str, Any], diagnostics_dir: str | pathlib.Path, prefix: str) -> pathlib.Path:
    """Le rapport de validation est écrit même en cas de rejet : il sert au diagnostic."""
    directory = pathlib.Path(diagnostics_dir)
    directory.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    path = directory / f"{prefix}-{stamp}.json"
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    return path
