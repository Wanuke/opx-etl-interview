import math

import polars as pl

from conftest import DELIVERIES, require_file

MAX_SCORE = 31.25
TOP_N_THRESHOLD = 3


def _read_scores():
    return pl.read_csv(require_file(DELIVERIES / "fact_scores_period25.csv"), infer_schema_length=None)


def test_scoring_output_schema_and_no_infinity():
    df = _read_scores()
    expected = {
        "location_id",
        "period_id",
        "kpi_id",
        "kpi_rule",
        "AC",
        "BU",
        "LY",
        "pct_improvement",
        "rank_ac",
        "rank_improvement",
        "score",
        "scoring_rule_used",
    }
    assert expected.issubset(set(df.columns))
    assert df.select(pl.col("period_id").n_unique()).item() == 1
    assert df.select(pl.col("period_id").first()).item() == 25

    numeric_cols = ["AC", "BU", "LY", "pct_improvement", "score"]
    values = []
    for row in df.select(numeric_cols).iter_rows():
        values.extend(row)
    assert not any(isinstance(v, float) and math.isinf(v) for v in values)


def test_rank_ac_respects_kpi_direction():
    df = _read_scores()

    expected = df.with_columns(
        pl.when(pl.col("kpi_rule") == 1)
        .then(pl.col("AC").rank("min").over(["kpi_id", "period_id"]))
        .otherwise((-pl.col("AC")).rank("min").over(["kpi_id", "period_id"]))
        .alias("expected_rank_ac")
    )

    mismatches = expected.filter(pl.col("rank_ac") != pl.col("expected_rank_ac"))
    assert mismatches.is_empty(), "rank_ac does not respect kpi_rule direction"


def test_top3_and_improvement_score_contracts():
    df = _read_scores()

    bad_top3 = df.filter(
        (pl.col("rank_ac") <= TOP_N_THRESHOLD)
        & ((pl.col("score") != MAX_SCORE) | (pl.col("scoring_rule_used") != "TOP3_AC"))
    )
    assert bad_top3.is_empty(), "TOP-3 rows must receive MAX_SCORE"

    bad_rest = df.filter(
        (pl.col("rank_ac") > TOP_N_THRESHOLD)
        & (
            (pl.col("scoring_rule_used") != "IMPROVEMENT_RANK")
            | (pl.col("score") < 0)
            | (pl.col("score") > MAX_SCORE)
        )
    )
    assert bad_rest.is_empty(), "Non-TOP-3 rows must use bounded improvement score"

    expected_imp = df.with_columns(
        (-pl.col("pct_improvement")).rank("min").over(["kpi_id", "period_id"]).alias("expected_rank_improvement")
    )
    mismatches = expected_imp.filter(
        pl.col("pct_improvement").is_not_null()
        & (pl.col("rank_improvement") != pl.col("expected_rank_improvement"))
    )
    assert mismatches.is_empty(), "rank_improvement must rank larger improvement first"
