from pathlib import Path

import polars as pl


ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "dados" / "raw" / "planning_export_raw.csv"
DIM_KPI = ROOT / "dados" / "dim" / "dim_kpi.csv"
DIM_LOCATIONS = ROOT / "dados" / "dim" / "dim_locations.csv"
DELIVERIES = ROOT / "entregas"


def parse_decimal_expr(column: str) -> pl.Expr:
    return (
        pl.col(column)
        .str.strip_chars()
        .str.replace_all(",", ".")
        .cast(pl.Float64, strict=False)
    )


def main() -> None:
    raw = pl.read_csv(RAW, infer_schema_length=None).with_columns(
        pl.col("location_name").str.strip_chars(),
        pl.col("source_file").str.strip_chars(),
        pl.col("line_number").cast(pl.Int64),
        pl.col("year").cast(pl.Int64),
        pl.col("month").cast(pl.Int64),
        pl.col("kpi_id").cast(pl.Int64),
        pl.col("AC").alias("AC_raw"),
        pl.col("BU").alias("BU_raw"),
        pl.col("LY").alias("LY_raw"),
        parse_decimal_expr("AC").alias("AC"),
        parse_decimal_expr("BU").alias("BU"),
        parse_decimal_expr("LY").alias("LY"),
    ).with_columns(
        ((pl.col("year") - 2024) * 12 + pl.col("month")).alias("period_id")
    )

    dim_kpi = pl.read_csv(DIM_KPI, infer_schema_length=None).select(["kpi_id", "kpi_rule"])
    dim_locations = (
        pl.read_csv(DIM_LOCATIONS, infer_schema_length=None)
        .filter(pl.col("valid_flag") == 1)
        .select(["location_id", "location_name"])
    )

    invalid_numeric = raw.filter(
        (pl.col("AC_raw").is_not_null() & pl.col("AC").is_null())
        | (pl.col("BU_raw").is_not_null() & pl.col("BU").is_null())
        | (pl.col("LY_raw").is_not_null() & pl.col("LY").is_null())
    )
    numeric_ok = raw.join(
        invalid_numeric.select(["source_file", "line_number"]),
        on=["source_file", "line_number"],
        how="anti",
    )

    kpi_orphans = numeric_ok.join(dim_kpi.select("kpi_id"), on="kpi_id", how="anti")
    kpi_ok = numeric_ok.join(dim_kpi, on="kpi_id", how="inner")

    nan_location = kpi_ok.join(dim_locations.select("location_name"), on="location_name", how="anti")
    bronze = (
        kpi_ok.join(dim_locations, on="location_name", how="inner")
        .select(
            [
                "source_file",
                "line_number",
                "year",
                "month",
                "period_id",
                "location_id",
                "location_name",
                "kpi_id",
                "kpi_code",
                "kpi_rule",
                "AC",
                "BU",
                "LY",
            ]
        )
        .sort(["source_file", "line_number"])
    )

    DELIVERIES.mkdir(parents=True, exist_ok=True)
    kpi_orphans.write_csv(DELIVERIES / "kpi_orphans.csv")
    nan_location.write_csv(DELIVERIES / "nan_location.csv")
    invalid_numeric.write_csv(DELIVERIES / "invalid_numeric.csv")
    bronze.write_csv(DELIVERIES / "brz_planning_export.csv")

    print(f"kpi_orphans={kpi_orphans.height}")
    print(f"nan_location={nan_location.height}")
    print(f"invalid_numeric={invalid_numeric.height}")
    print(f"bronze={bronze.height}")


if __name__ == "__main__":
    main()
