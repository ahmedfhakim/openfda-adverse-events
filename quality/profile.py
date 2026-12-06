import pandas as pd

LAKE_PATH = "lake/reports"

def load_reports(path=LAKE_PATH):
    df = pd.read_parquet(path)
    df["receive_date"] = pd.to_datetime(df["receive_date"].astype(str))
    return df

def profile_columns(df):
    """One row per column: type, % null, number of distinct values."""
    return pd.DataFrame({
        "dtype": df.dtypes.astype(str),
        "null_pct": (df.isna().mean() * 100).round(1),
        "distinct": df.nunique(),
    })

def numeric_summary(df):
    """Count, mean, std, min, quartiles, max for numeric columns."""
    return df[["patient_age", "num_drugs", "num_reactions"]].describe().round(2)


def daily_summary(df):
    """One row per day: volume and quality rates."""
    daily = df.groupby("receive_date").agg(
        reports=("safety_report_id", "count"),
        serious_rate=("serious", lambda s: (s == True).mean()),
        missing_age_rate=("patient_age", lambda s: s.isna().mean()),
        avg_drugs=("num_drugs", "mean"),
    )
    daily["weekday"] = daily.index.day_name()
    return daily.round(3)


if __name__ == "__main__":
    df = load_reports()
    print(f"Rows: {len(df):,}   Days: {df['receive_date'].nunique()}\n")
    print("== Columns ==")
    print(profile_columns(df), "\n")
    print("== Numeric ==")
    print(numeric_summary(df), "\n")
    print("== Age units ==")
    print(df["patient_age_unit"].value_counts(dropna=False), "\n")
    print("== Duplicates (report ids with >1 version) ==")
    print(df["safety_report_id"].duplicated().sum(), "\n")
    print("== Daily ==")
    print(daily_summary(df).head(14))