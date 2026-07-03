# =============================================================================
# TAREFA 1 [CORE] - Idempotencia e grao de escrita
# =============================================================================
#
# Correcao aplicada:
# - respeitar freeze em control_period.status = true
# - filtrar o staging para apenas o period_id processado
# - deduplicar o source no grao natural antes da escrita
# - usar DELETE por period_id + INSERT para fatos de KPI
# - marcar o periodo como processado tambem para periodo novo
#
# Grao natural: (location_id, period_id, kpi_id)
# =============================================================================

from pyspark.sql import functions as F
from delta.tables import DeltaTable

FACT_TABLE = "opx_gold.fact_alpha_kpi"
CONTROL_TABLE = "opx_ctrl.control_period"
DOMAIN = "alpha"
RUN_ID = "run-abc123"
PERIOD_START = 25
GRAIN = ["location_id", "period_id", "kpi_id"]


def get_control_status(period_id: int):
    """None = nunca processado | True = processado/congelado | False = reprocessar."""
    rows = spark.sql(f"""
        SELECT status FROM {CONTROL_TABLE}
        WHERE period_id = {period_id} AND domain = '{DOMAIN}'
    """).collect()
    return None if not rows else rows[0]["status"]


def mark_processed(period_id: int):
    spark.sql(f"""
        MERGE INTO {CONTROL_TABLE} AS t
        USING (SELECT {period_id} AS period_id, '{DOMAIN}' AS domain) AS s
        ON t.period_id = s.period_id AND t.domain = s.domain
        WHEN MATCHED THEN UPDATE SET status = true, last_run_id = '{RUN_ID}',
                                     last_updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (period_id, domain, status, last_run_id, last_updated_at)
            VALUES (s.period_id, s.domain, true, '{RUN_ID}', current_timestamp())
    """)


def sync_period(df_staging, period_id: int):
    """
    df_staging: DataFrame ja computado com colunas
        (location_id, period_id, kpi_id, kpi_rule, AC, BU, LY, score, scoring_rule_used)
    Pode conter mais de um period_id; aqui processamos apenas `period_id`.
    """
    if period_id < PERIOD_START:
        return

    status = get_control_status(period_id)
    if status is True:
        print(f"period {period_id}: congelado/processado, skip")
        return

    df_period = df_staging.filter(F.col("period_id") == period_id)
    duplicate_count = df_period.groupBy(GRAIN).count().filter(F.col("count") > 1).count()
    if duplicate_count:
        raise ValueError(f"period {period_id}: staging duplicado no grao {GRAIN}")

    fact = DeltaTable.forName(spark, FACT_TABLE)
    fact.delete(F.col("period_id") == period_id)
    df_period.write.mode("append").saveAsTable(FACT_TABLE)

    mark_processed(period_id)
    print(f"period {period_id}: delete-by-period + insert concluido")


available_periods = [25, 26, 27]
for p in available_periods:
    sync_period(df_staging, p)
