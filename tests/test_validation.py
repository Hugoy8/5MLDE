import pytest

from bikeshare.validation import validate_frame
from tests.conftest import make_hours


@pytest.fixture(scope="module")
def batch():
    return make_hours(["2011-05"])


def failures(report):
    return {(f["expectation"], f["column"]) for f in report["failures"]}


def test_conforming_batch_passes(batch):
    report = validate_frame(batch, "ok")
    assert report["success"], report["failures"]
    assert report["gx_expectations"] > 30


def test_missing_column_is_rejected(batch):
    report = validate_frame(batch.drop(columns=["temp"]), "sans-temp")
    assert ("expect_table_columns_to_match_set", None) in failures(report)


@pytest.mark.parametrize(("column", "value"), [("hum", 1.4), ("hr", 24), ("weathersit", 5), ("cnt", -1)])
def test_out_of_range_value_is_rejected(batch, column, value):
    frame = batch.copy()
    frame.loc[3, column] = value
    assert ("expect_column_values_to_be_between", column) in failures(validate_frame(frame, column))


def test_target_must_equal_casual_plus_registered(batch):
    frame = batch.copy()
    frame.loc[0, "cnt"] += 1
    assert ("cnt = casual + registered", None) in failures(validate_frame(frame, "somme"))


def test_incoherent_calendar_is_rejected(batch):
    frame = batch.copy()
    frame.loc[0, "workingday"] = 1 - frame.loc[0, "workingday"]
    frame.loc[1, "mnth"] = 1
    found = failures(validate_frame(frame, "calendrier"))
    assert ("workingday cohérent avec holiday et weekday", None) in found
    assert ("mnth cohérent avec dteday", None) in found


def test_duplicate_hour_and_already_integrated_hour_are_rejected(batch):
    duplicated = batch.copy()
    duplicated.loc[1, ["dteday", "hr"]] = duplicated.loc[0, ["dteday", "hr"]].to_numpy()
    assert ("expect_compound_columns_to_be_unique", None) in failures(validate_frame(duplicated, "doublon"))

    known = {(batch.loc[0, "dteday"], int(batch.loc[0, "hr"]))}
    report = validate_frame(batch, "rejeu", known_keys=known)
    assert ("heure déjà intégrée par un lot précédent", None) in failures(report)


def test_batch_larger_than_a_month_is_rejected():
    two_months = make_hours(["2011-05", "2011-06"])
    assert ("expect_table_row_count_to_be_between", None) in failures(validate_frame(two_months, "trop"))
    assert validate_frame(two_months, "courant", max_rows=None)["success"]
