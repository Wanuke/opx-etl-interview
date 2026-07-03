from pathlib import Path

import polars as pl


ROOT = Path(__file__).resolve().parents[1]
INPUT = ROOT / "dados" / "task2" / "kpi_scoring_input.csv"
OUTPUT = ROOT / "entregas" / "fact_scores_period25.csv"

TOTAL_BUS = 14
MAX_SCORE = 31.25
SCORE_STEP = MAX_SCORE / (TOTAL_BUS - 1)
TOP_N_THRESHOLD = 3

OUTPUT_COLUMNS = [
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
]


def compute_scores(df: pl.DataFrame) -> pl.DataFrame:
    df = df.with_columns(
        pl.when(pl.col("LY").is_null() | (pl.col("LY") == 0))
        .then(None)
        .when(pl.col("kpi_rule") == 1)
        .then(((pl.col("LY") - pl.col("AC")) / pl.col("LY").abs()) * 100)
        .otherwise(((pl.col("AC") - pl.col("LY")) / pl.col("LY").abs()) * 100)
        .alias("pct_improvement")
    )

    df = df.with_columns(
        pl.when(pl.col("kpi_rule") == 1)
        .then(pl.col("AC").rank("min").over(["kpi_id", "period_id"]))
        .otherwise((-pl.col("AC")).rank("min").over(["kpi_id", "period_id"]))
        .cast(pl.Int64)
        .alias("rank_ac")
    )

    non_null_count = pl.col("pct_improvement").is_not_null().sum().over(["kpi_id", "period_id"])
    rank_non_null = (-pl.col("pct_improvement")).rank("min").over(["kpi_id", "period_id"])

    df = df.with_columns(
        pl.when(pl.col("pct_improvement").is_null())
        .then(non_null_count + 1)
        .otherwise(rank_non_null)
        .cast(pl.Int64)
        .alias("rank_improvement")
    )

    improvement_score = (
        ((pl.lit(TOTAL_BUS) - pl.col("rank_improvement")) * pl.lit(SCORE_STEP))
        .clip(0.0, MAX_SCORE)
    )

    return (
        df.with_columns(
            pl.when(pl.col("rank_ac") <= TOP_N_THRESHOLD)
            .then(pl.lit(MAX_SCORE))
            .otherwise(improvement_score)
            .alias("score"),
            pl.when(pl.col("rank_ac") <= TOP_N_THRESHOLD)
            .then(pl.lit("TOP3_AC"))
            .otherwise(pl.lit("IMPROVEMENT_RANK"))
            .alias("scoring_rule_used"),
        )
        .select(OUTPUT_COLUMNS)
        .sort(["period_id", "kpi_id", "location_id"])
    )


def main() -> None:
    df = pl.read_csv(INPUT, infer_schema_length=None).filter(pl.col("period_id") == 25)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    compute_scores(df).write_csv(OUTPUT)
    print(f"wrote {OUTPUT}")


if __name__ == "__main__":
    main()
