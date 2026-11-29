from datetime import date

import pytest

from ingest import DataQualityError, check_quality, flatten_report


def test_flatten_full_record():
    record = {
        "safetyreportid": "123",
        "safetyreportversion": "2",
        "receivedate": "20250101",
        "serious": "1",
        "occurcountry": "US",
        "patient": {
            "patientsex": "2",
            "patientonsetage": "46",
            "drug": [{"medicinalproduct": "A"}, {"medicinalproduct": "B"}],
            "reaction": [{"reactionmeddrapt": "Nausea"}],
        },
    }
    row = flatten_report(record)
    assert row["safety_report_id"] == "123"
    assert row["patient_sex"] == "2"
    assert row["num_drugs"] == 2
    assert row["num_reactions"] == 1


def test_flatten_missing_fields():
    row = flatten_report({"safetyreportid": "999"})
    assert row["safety_report_id"] == "999"
    assert row["country"] is None
    assert row["patient_age"] is None
    assert row["num_drugs"] == 0
    assert row["num_reactions"] == 0


# --- Data quality checks ---

GOOD_ROW = {
    "safety_report_id": "1",
    "report_version": 1,
    "receive_date": date(2025, 1, 1),
    "serious": True,
}


def test_quality_passes_on_good_rows():
    check_quality([GOOD_ROW, {**GOOD_ROW, "safety_report_id": "2"}], date(2025, 1, 1))


def test_quality_fails_on_empty_day():
    with pytest.raises(DataQualityError, match="0 rows"):
        check_quality([], date(2025, 1, 1))


def test_quality_fails_on_duplicates():
    with pytest.raises(DataQualityError, match="duplicate"):
        check_quality([GOOD_ROW, GOOD_ROW], date(2025, 1, 1))


def test_quality_fails_on_wrong_day():
    with pytest.raises(DataQualityError, match="receive_date"):
        check_quality([GOOD_ROW], date(2025, 1, 2))