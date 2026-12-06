import pandas as pd
from quality.profile import load_reports, daily_summary

METRICS = ["reports", "serious_rate", "missing_age_rate"]
HOLIDAYS = pd.to_datetime(["2025-01-01", "2025-01-20", "2025-02-17"])  # federal holidays


def score_metric(daily, metric, window="28D", min_periods=5):
    """Z-score each day against the previous `window` of the same day type."""
    is_weekend = daily.index.day_of_week >= 5                      # CHANGED
    parts = []
    for weekend, values in daily[metric].groupby(is_weekend):
        baseline = values.mask(values.index.isin(HOLIDAYS))        # NEW
        history = baseline.rolling(window, closed="left", min_periods=min_periods)  # CHANGED
        expected = history.mean()
        std = history.std().replace(0, float("nan"))   # avoid divide-by-zero
        parts.append(pd.DataFrame({
            "metric": metric,
            "value": values,
            "expected": expected.round(3),
            "z": ((values - expected) / std).round(2),
            "day_type": "weekend" if weekend else "weekday",
        }))
    return pd.concat(parts).sort_index()


def find_anomalies(daily, metrics=METRICS, threshold=3.0, **kwargs):
    """Rows where a metric is `threshold`+ standard deviations from normal."""
    scored = pd.concat([score_metric(daily, m, **kwargs) for m in metrics])
    return scored[scored["z"].abs() >= threshold].sort_index()


if __name__ == "__main__":
    daily = daily_summary(load_reports())
    anomalies = find_anomalies(daily)
    print(f"Scored {len(daily)} days → {len(anomalies)} anomalies\n")
    print(anomalies)
    anomalies.to_csv("quality/anomalies.csv")