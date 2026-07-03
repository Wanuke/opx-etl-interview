import polars as pl

from conftest import DATA, DELIVERIES, require_file

GRAIN = ["location_id", "period_id", "kpi_id"]
VALUE_COLUMNS = ["kpi_rule", "AC", "BU", "LY", "score", "scoring_rule_used"]


def _read_csv(path):
    return pl.read_csv(path, infer_schema_length=None)


def test_fact_final_state_contract():
    final = _read_csv(require_file(DELIVERIES / "fact_final_state.csv"))
    current = _read_csv(DATA / "task1" / "fact_current_state.csv")
    staging = _read_csv(DATA / "task1" / "staging_scores.csv")

    duplicated = final.group_by(GRAIN).len().filter(pl.col("len") > 1)
    assert duplicated.is_empty(), "Final fact has duplicated natural-grain rows"

    final_p25 = final.filter(pl.col("period_id") == 25).sort(GRAIN)
    current_p25 = current.filter(pl.col("period_id") == 25).sort(GRAIN)
    assert final_p25.select(current_p25.columns).equals(current_p25)

    for period_id in [26, 27]:
        final_period = final.filter(pl.col("period_id") == period_id).sort(GRAIN)
        staging_period = staging.filter(pl.col("period_id") == period_id).sort(GRAIN)

        assert final_period.select(GRAIN).equals(staging_period.select(GRAIN))
        comparable = [c for c in VALUE_COLUMNS if c in final_period.columns and c in staging_period.columns]
        assert final_period.select(GRAIN + comparable).equals(staging_period.select(GRAIN + comparable))


def test_fact_period_26_has_no_ghost_rows():
    final = _read_csv(require_file(DELIVERIES / "fact_final_state.csv"))
    staging = _read_csv(DATA / "task1" / "staging_scores.csv")

    final_26 = final.filter(pl.col("period_id") == 26).select(GRAIN)
    staging_26 = staging.filter(pl.col("period_id") == 26).select(GRAIN)
    ghosts = final_26.join(staging_26, on=GRAIN, how="anti")

    assert ghosts.is_empty(), "Period 26 still has rows absent from staging"
