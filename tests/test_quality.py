import pandas as pd
from quality.profile import profile_columns
from quality.anomalies import find_anomalies


def test_profile_columns_null_pct():
    df = pd.DataFrame({"age": [30, None, 50, None]})
    assert profile_columns(df).loc["age", "null_pct"] == 50.0


def test_flags_a_spike():
    days = pd.bdate_range("2025-03-03", periods=30)          # weekdays only
    values = [100 + (i % 2) * 4 for i in range(30)]          # normal: 100 or 104
    values[-1] = 200                                         # the spike
    daily = pd.DataFrame({"reports": values}, index=days)
    anomalies = find_anomalies(daily, metrics=["reports"])
    assert list(anomalies.index) == [days[-1]]


def test_weekend_drop_is_not_an_anomaly():
    days = pd.date_range("2025-03-03", periods=56)
    values = [
        15 + (i % 2) if d.day_of_week >= 5 else 100 + (i % 2) * 4
        for i, d in enumerate(days)
    ]
    daily = pd.DataFrame({"reports": values}, index=days)
    assert find_anomalies(daily, metrics=["reports"]).empty