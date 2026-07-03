# =============================================================================
# TAREFA 4 - Cast/limpeza/DQ no Bronze
# =============================================================================
#
# Objetivo:
# - Bronze le raw, limpa, casteia, calcula period_id e executa quality gates.
# - Gold recebe entrada tipada/limpa do Silver e nao faz cast/replace/lookup.
#
# Decisoes:
# - QG-A KPI lookup: diagnostica orfaos e exclui do fluxo limpo.
# - QG-B location lookup: WARN, diagnostica locations sem match valido e exclui.
# - QG-N numeric cast: preserva valores invalidos em quarentena e exclui do fluxo limpo.
# - Bronze idempotente: MERGE por (source_file, line_number).
# =============================================================================

from pyspark.sql import functions as F
from delta.tables import DeltaTable

BRONZE_TABLE = "opx_bronze.brz_planning_export"
SILVER_TABLE = "opx_silver.nlz_planning_kpi"
FACT_TABLE = "opx_gold.fact_alpha_kpi"
DOMAIN = "alpha"
RUN_ID = "run-abc123"


def normalize_decimal(col_name: str):
    return F.regexp_replace(F.trim(F.col(col_name)), ",", ".").cast("decimal(20,4)")


def record_control_dq(run_id, domain, gate, severity, passed, rows_affected, diagnostic_path):
    spark.sql(f"""
        INSERT INTO opx_ctrl.control_dq
        (run_id, domain, gate, severity, passed, rows_affected, diagnostic_path, created_at)
        VALUES (
            '{run_id}',
            '{domain}',
            '{gate}',
            '{severity}',
            {str(passed).lower()},
            {rows_affected},
            {f"'{diagnostic_path}'" if diagnostic_path else "NULL"},
            current_timestamp()
        )
    """)


def run_gate_location(df, dim_locations, run_id, domain):
    valid_locations = (
        dim_locations
        .filter(F.col("valid_flag") == 1)
        .select("location_id", "location_name")
    )

    diagnostic = (
        df.join(valid_locations.select("location_name"), on="location_name", how="left_anti")
    )
    rows_affected = diagnostic.count()
    diagnostic_path = None

    if rows_affected:
        diagnostic_path = f"dbfs:/diagnostics/{domain}/{run_id}/nan_location"
        diagnostic.write.mode("overwrite").format("delta").save(diagnostic_path)

    df_ok = df.join(valid_locations, on="location_name", how="inner")
    result = {
        "gate": "QG-B",
        "passed": rows_affected == 0,
        "rows_affected": rows_affected,
        "diagnostic_path": diagnostic_path,
    }
    record_control_dq(
        run_id=run_id,
        domain=domain,
        gate="QG-B",
        severity="WARN",
        passed=rows_affected == 0,
        rows_affected=rows_affected,
        diagnostic_path=diagnostic_path,
    )
    return df_ok, result


def build_bronze(df_raw, dim_kpi, dim_locations, run_id, domain):
    typed = (
        df_raw
        .withColumn("location_name", F.trim(F.col("location_name")))
        .withColumn("source_file", F.trim(F.col("source_file")))
        .withColumn("line_number", F.col("line_number").cast("long"))
        .withColumn("year", F.col("year").cast("int"))
        .withColumn("month", F.col("month").cast("int"))
        .withColumn("kpi_id", F.col("kpi_id").cast("long"))
        .withColumn("AC_raw", F.col("AC"))
        .withColumn("BU_raw", F.col("BU"))
        .withColumn("LY_raw", F.col("LY"))
        .withColumn("AC", normalize_decimal("AC"))
        .withColumn("BU", normalize_decimal("BU"))
        .withColumn("LY", normalize_decimal("LY"))
        .withColumn("period_id", (F.col("year") - F.lit(2024)) * F.lit(12) + F.col("month"))
    )

    invalid_numeric = typed.filter(
        F.col("AC_raw").isNotNull() & F.col("AC").isNull()
        | F.col("BU_raw").isNotNull() & F.col("BU").isNull()
        | F.col("LY_raw").isNotNull() & F.col("LY").isNull()
    )
    invalid_numeric_path = f"dbfs:/diagnostics/{domain}/{run_id}/invalid_numeric"
    invalid_numeric_count = invalid_numeric.count()
    invalid_numeric.write.mode("overwrite").format("delta").save(invalid_numeric_path)
    record_control_dq(
        run_id=run_id,
        domain=domain,
        gate="QG-N",
        severity="WARN",
        passed=invalid_numeric_count == 0,
        rows_affected=invalid_numeric_count,
        diagnostic_path=invalid_numeric_path if invalid_numeric_count else None,
    )

    numeric_ok = typed.join(
        invalid_numeric.select("source_file", "line_number"),
        on=["source_file", "line_number"],
        how="left_anti",
    )

    kpi_orphans = numeric_ok.join(dim_kpi.select("kpi_id"), on="kpi_id", how="left_anti")
    kpi_orphans_path = f"dbfs:/diagnostics/{domain}/{run_id}/kpi_orphans"
    kpi_orphans_count = kpi_orphans.count()
    kpi_orphans.write.mode("overwrite").format("delta").save(kpi_orphans_path)
    record_control_dq(
        run_id=run_id,
        domain=domain,
        gate="QG-A",
        severity="WARN",
        passed=kpi_orphans_count == 0,
        rows_affected=kpi_orphans_count,
        diagnostic_path=kpi_orphans_path if kpi_orphans_count else None,
    )

    kpi_ok = numeric_ok.join(dim_kpi.select("kpi_id", "kpi_rule"), on="kpi_id", how="inner")
    loc_ok, qg_b = run_gate_location(kpi_ok, dim_locations, run_id, domain)

    return loc_ok.select(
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
    ), qg_b


def write_bronze_idempotent(df_bronze):
    target = DeltaTable.forName(spark, BRONZE_TABLE)
    (
        target.alias("t")
        .merge(
            df_bronze.alias("s"),
            "t.source_file = s.source_file AND t.line_number = s.line_number",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def build_gold_fact(period_id: int):
    df_silver = spark.table(SILVER_TABLE).filter(F.col("period_id") == period_id)
    fact = DeltaTable.forName(spark, FACT_TABLE)
    fact.delete(F.col("period_id") == period_id)
    df_silver.write.mode("append").saveAsTable(FACT_TABLE)
