from ingest import flatten_report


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