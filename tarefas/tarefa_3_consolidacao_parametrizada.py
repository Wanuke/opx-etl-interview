# =============================================================================
# TAREFA 3 - Consolidacao parametrizada alpha/beta/gamma
# =============================================================================
#
# Notebook alvo: gold/02_fact_kpi
#
# O que fica parametrizado:
# - domain
# - nivel geografico
# - tabela Silver de entrada
# - tabela auxiliar de scope
# - prefixo das colunas int/sust/hurdle
# - tabela Gold de destino
#
# O que fica comum:
# - leitura de Silver ja tipado/limpo
# - filtro da aux vigente
# - normalizacao da aux para nomes canonicos
# - join no grao (location_id, kpi_id)
# - escrita idempotente DELETE period_id + INSERT
# - protecao por control_period.status
# =============================================================================

from pyspark.sql import functions as F
from delta.tables import DeltaTable


dbutils.widgets.dropdown("domain", "alpha", ["alpha", "beta", "gamma"])
dbutils.widgets.text("period_id", "25")
dbutils.widgets.text("run_id", "manual-run")

DOMAIN = dbutils.widgets.get("domain")
PERIOD_ID = int(dbutils.widgets.get("period_id"))
RUN_ID = dbutils.widgets.get("run_id")

CONTROL_TABLE = "opx_ctrl.control_period"

DOMAIN_CONFIG = {
    "alpha": {
        "level": "site",
        "silver": "opx_silver.nlz_planning_kpi_site",
        "aux": "ref.snap_aux_alpha_kpi_site",
        "prefix": "alpha",
        "target": "opx_gold.fact_alpha_kpi",
    },
    "beta": {
        "level": "hub",
        "silver": "opx_silver.nlz_planning_kpi_hub",
        "aux": "ref.snap_aux_beta_kpi_hub",
        "prefix": "beta",
        "target": "opx_gold.fact_beta_kpi",
    },
    "gamma": {
        "level": "region",
        "silver": "opx_silver.nlz_planning_kpi_region",
        "aux": "ref.snap_aux_gamma_kpi_region",
        "prefix": "gamma",
        "target": "opx_gold.fact_gamma_kpi",
    },
}

GRAIN = ["location_id", "period_id", "kpi_id"]


def get_cfg(domain: str) -> dict:
    if domain not in DOMAIN_CONFIG:
        raise ValueError(f"domain invalido: {domain}. Esperado: {sorted(DOMAIN_CONFIG)}")
    return DOMAIN_CONFIG[domain]


def get_control_status(domain: str, period_id: int):
    rows = spark.sql(f"""
        SELECT status
        FROM {CONTROL_TABLE}
        WHERE domain = '{domain}' AND period_id = {period_id}
    """).collect()
    return None if not rows else rows[0]["status"]


def mark_processed(domain: str, period_id: int, run_id: str):
    spark.sql(f"""
        MERGE INTO {CONTROL_TABLE} AS t
        USING (SELECT {period_id} AS period_id, '{domain}' AS domain) AS s
        ON t.period_id = s.period_id AND t.domain = s.domain
        WHEN MATCHED THEN UPDATE SET status = true,
                                     last_run_id = '{run_id}',
                                     last_updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (period_id, domain, status, last_run_id, last_updated_at)
            VALUES (s.period_id, s.domain, true, '{run_id}', current_timestamp())
    """)


def clean_aux(df_aux, prefix: str):
    return df_aux.select(
        F.col("location_id").cast("long").alias("location_id"),
        F.col("kpi_id").cast("long").alias("kpi_id"),
        F.col(f"{prefix}_kpi_int").alias("kpi_int"),
        F.col(f"{prefix}_kpi_int_mand").cast("int").alias("kpi_int_mand"),
        F.col(f"{prefix}_kpi_sust").alias("kpi_sust"),
        F.col(f"{prefix}_kpi_sust_mand").cast("int").alias("kpi_sust_mand"),
        F.col(f"{prefix}_kpi_exc_hurdle").cast("double").alias("kpi_exc_hurdle"),
    )


def read_inputs(cfg: dict, period_id: int):
    df_kpi = spark.table(cfg["silver"]).filter(F.col("period_id") == period_id)
    df_aux = (
        spark.table(cfg["aux"])
        .filter((F.col("valid") == F.lit(True)) & F.col("end_date_fmt").isNull())
    )
    return df_kpi, clean_aux(df_aux, cfg["prefix"])


def build_fact(df_kpi, df_aux):
    return (
        df_kpi.join(df_aux, on=["location_id", "kpi_id"], how="left")
        .withColumn("_rule_version", F.lit("CONFIG_JOIN-v1"))
        .withColumn("_run_id", F.lit(RUN_ID))
    )


def assert_unique_grain(df):
    duplicated = df.groupBy(GRAIN).count().filter(F.col("count") > 1)
    if duplicated.limit(1).count() > 0:
        raise ValueError(f"saida duplicada no grao {GRAIN}")


def write_fact_idempotent(df_fact, target: str, domain: str, period_id: int, run_id: str):
    status = get_control_status(domain, period_id)
    if status is True:
        raise RuntimeError(f"period_id={period_id}, domain={domain} congelado em control_period")

    assert_unique_grain(df_fact)
    fact = DeltaTable.forName(spark, target)
    fact.delete(F.col("period_id") == period_id)
    df_fact.write.mode("append").saveAsTable(target)
    mark_processed(domain, period_id, run_id)


cfg = get_cfg(DOMAIN)
df_kpi, df_aux = read_inputs(cfg, PERIOD_ID)
df_fact = build_fact(df_kpi, df_aux)
write_fact_idempotent(df_fact, cfg["target"], DOMAIN, PERIOD_ID, RUN_ID)
