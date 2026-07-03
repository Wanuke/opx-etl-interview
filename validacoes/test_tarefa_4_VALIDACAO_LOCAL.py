import polars as pl

from conftest import DATA, DELIVERIES, require_file


def _read_csv(path):
    return pl.read_csv(path, infer_schema_length=None)


def test_bronze_output_is_typed_and_has_period_id():
    bronze = _read_csv(require_file(DELIVERIES / "brz_planning_export.csv"))
    assert {"year", "month", "period_id", "kpi_id", "AC", "BU", "LY"}.issubset(set(bronze.columns))

    expected_period = (pl.col("year") - 2024) * 12 + pl.col("month")
    bad_period = bronze.filter(pl.col("period_id") != expected_period)
    assert bad_period.is_empty(), "period_id does not follow the OPX calendar rule"

    for col in ["AC", "BU", "LY"]:
        assert bronze.schema[col].is_numeric(), f"{col} must be numeric in Bronze"


def test_kpi_orphans_do_not_match_dim_kpi():
    orphans = _read_csv(require_file(DELIVERIES / "kpi_orphans.csv"))
    dim_kpi = _read_csv(DATA / "dim" / "dim_kpi.csv").select("kpi_id")

    if orphans.is_empty():
        return

    matched = orphans.join(dim_kpi, on="kpi_id", how="inner")
    assert matched.is_empty(), "kpi_orphans.csv contains KPI ids that exist in dim_kpi"


def test_nan_location_does_not_match_valid_dim_locations():
    nan_location = _read_csv(require_file(DELIVERIES / "nan_location.csv"))
    dim_locations = (
        _read_csv(DATA / "dim" / "dim_locations.csv")
        .filter(pl.col("valid_flag") == 1)
        .select("location_name")
        .unique()
    )

    if nan_location.is_empty():
        return

    matched = nan_location.join(dim_locations, on="location_name", how="inner")
    assert matched.is_empty(), "nan_location.csv contains locations valid in dim_locations"


def test_invalid_numeric_is_quarantined_out_of_bronze():
    invalid_numeric = _read_csv(require_file(DELIVERIES / "invalid_numeric.csv"))
    bronze = _read_csv(require_file(DELIVERIES / "brz_planning_export.csv"))

    assert invalid_numeric.height == 3

    invalid_keys = invalid_numeric.select(["source_file", "line_number"])
    leaked = bronze.join(invalid_keys, on=["source_file", "line_number"], how="inner")
    assert leaked.is_empty(), "Invalid numeric rows must not propagate to clean Bronze"
