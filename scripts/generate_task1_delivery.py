from pathlib import Path

import polars as pl


ROOT = Path(__file__).resolve().parents[1]
FACT_CURRENT = ROOT / "dados" / "task1" / "fact_current_state.csv"
STAGING = ROOT / "dados" / "task1" / "staging_scores.csv"
CONTROL = ROOT / "dados" / "control" / "control_period.csv"
OUTPUT = ROOT / "entregas" / "fact_final_state.csv"

DOMAIN = "alpha"
PERIOD_START = 25
GRAIN = ["location_id", "period_id", "kpi_id"]


def control_status(control: pl.DataFrame, period_id: int) -> bool | None:
    rows = control.filter((pl.col("period_id") == period_id) & (pl.col("domain") == DOMAIN))
    if rows.is_empty():
        return None
    value = rows.select("status").item()
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() == "true"


def sync_period(fact: pl.DataFrame, staging: pl.DataFrame, control: pl.DataFrame, period_id: int) -> pl.DataFrame:
    if period_id < PERIOD_START:
        return fact

    status = control_status(control, period_id)
    if status is True:
        return fact

    period_rows = staging.filter(pl.col("period_id") == period_id)
    duplicates = period_rows.group_by(GRAIN).len().filter(pl.col("len") > 1)
    if not duplicates.is_empty():
        raise ValueError(f"staging duplicated at grain for period {period_id}: {duplicates.rows()}")

    fact_without_period = fact.filter(pl.col("period_id") != period_id)
    return pl.concat([fact_without_period, period_rows], how="vertical").sort(["period_id", "kpi_id", "location_id"])


def main() -> None:
    fact = pl.read_csv(FACT_CURRENT, infer_schema_length=None)
    staging = pl.read_csv(STAGING, infer_schema_length=None)
    control = pl.read_csv(CONTROL, infer_schema_length=None)

    for period_id in [25, 26, 27]:
        fact = sync_period(fact, staging, control, period_id)

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    fact.write_csv(OUTPUT)
    print(f"wrote {OUTPUT}")


if __name__ == "__main__":
    main()
