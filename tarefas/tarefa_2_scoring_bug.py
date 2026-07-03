# =============================================================================
# TAREFA 2 [CORE] - Bug de scoring (Scorecard)
# =============================================================================
#
# Contexto resumido:
# - kpi_rule = 1 -> menor e melhor (rank por AC ASC)
# - kpi_rule = 2 -> maior e melhor (rank por AC DESC)
# - pct_improvement e sign-adjusted: positivo sempre significa melhora vs LY
# - rank_improvement: maior pct_improvement = melhor rank
# - TOP-3 por AC recebe MAX_SCORE; demais usam score proporcional por improvement
#
# Bugs corrigidos:
# - pct_improvement nao ajustava sinal para kpi_rule = 1
# - LY = 0 gerava divisao por zero / Infinity
# - rank_ac estava invertido para os dois tipos de KPI
# - rank_improvement premiava menor improvement
# - score proporcional nao tinha cap superior defensivo
# =============================================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window

TOTAL_BUS = 14
MAX_SCORE = 31.25
SCORE_STEP = MAX_SCORE / (TOTAL_BUS - 1)
TOP_N_THRESHOLD = 3


def compute_scores(df):
    """
    Entrada: df com (location_id, period_id, kpi_id, kpi_rule, AC, BU, LY)
    Saida: + pct_improvement, rank_ac, rank_improvement, score, scoring_rule_used
    """

    safe_denominator = F.when(
        F.col("LY").isNull() | (F.col("LY") == 0),
        F.lit(None).cast("double"),
    ).otherwise(F.abs(F.col("LY")).cast("double"))

    improvement_delta = F.when(
        F.col("kpi_rule").cast("int") == 1,
        F.col("LY") - F.col("AC"),
    ).otherwise(
        F.col("AC") - F.col("LY"),
    )

    df = df.withColumn(
        "pct_improvement",
        ((improvement_delta.cast("double") / safe_denominator) * 100).cast("double"),
    )

    w_ac_asc = Window.partitionBy("kpi_id", "period_id").orderBy(F.col("AC").asc_nulls_last())
    w_ac_desc = Window.partitionBy("kpi_id", "period_id").orderBy(F.col("AC").desc_nulls_last())

    df = df.withColumn(
        "rank_ac",
        F.when(F.col("kpi_rule").cast("int") == 1, F.rank().over(w_ac_asc)).otherwise(
            F.rank().over(w_ac_desc)
        ),
    )

    w_imp = Window.partitionBy("kpi_id", "period_id").orderBy(
        F.col("pct_improvement").desc_nulls_last()
    )
    df = df.withColumn("rank_improvement", F.rank().over(w_imp))

    improvement_score = F.least(
        F.lit(MAX_SCORE),
        F.greatest(
            F.lit(0.0),
            (F.lit(TOTAL_BUS) - F.col("rank_improvement")) * F.lit(SCORE_STEP),
        ),
    )

    df = df.withColumn(
        "score",
        F.when(F.col("rank_ac") <= TOP_N_THRESHOLD, F.lit(MAX_SCORE)).otherwise(
            improvement_score
        ),
    ).withColumn(
        "scoring_rule_used",
        F.when(F.col("rank_ac") <= TOP_N_THRESHOLD, F.lit("TOP3_AC")).otherwise(
            F.lit("IMPROVEMENT_RANK")
        ),
    )

    return df
