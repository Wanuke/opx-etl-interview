# =============================================================================
# TAREFA 5  [CORE]  —  Rules registry: resolver FY + sub-FY   (tempo sugerido: 50 min)
# =============================================================================
#
# Esta tarefa é 100% Python puro e RODA LOCALMENTE. Não precisa de Spark.
#
#     cd tarefa_5_rules_registry/
#     pytest -q                # << precisa ficar 100% verde
#
# CONTEXTO (briefing §4.5)
# ------------------------
# Na nova arquitetura, cada regra de negócio (BR) / normalização (NR) vira uma
# função registrada com @register. Múltiplas VERSÕES da mesma `code` coexistem,
# cada uma válida numa janela de tempo. O dispatcher resolve, para um dado
# period_id, QUAL versão roda.
#
# A janela é sempre um intervalo FECHADO em period_id (chave universal de tempo,
# Jan/2024 = 1). `applies_from_fy` / `applies_until_fy` são "açúcar sintático"
# que o registry expande para period_id. Bounds explícitos em period_id
# (applies_from_period_id / applies_until_period_id) permitem janelas SUB-FY e
# têm precedência sobre o açúcar de FY quando ambos são dados.
#
# Contrato (NÃO pode haver escolha silenciosa):
#   - 0 versões cobrem o period_id  -> levanta RuleNotApplicable
#   - >1 versões cobrem o period_id -> levanta RuleAmbiguous
#   - exatamente 1                  -> retorna essa versão
#
# SUA TAREFA
# ----------
# 1. Implemente `resolve_rule(code, period_id)` (marcado com TODO). O `register`,
#    os helpers de tempo e `apply_rule` já estão prontos — leia-os.
# 2. Faça `pytest` ficar 100% verde (a suíte test_registry.py é a especificação).
# 3. Adicione no MÍNIMO 2 testes seus em test_registry.py para casos que a suíte
#    NÃO cobre (ex.: borda exata de uma janela, gap de 1 mês entre versões).
# 4. No RESPOSTAS.md: por que "escolha silenciosa" (pegar a primeira que casar,
#    ou a última registrada) é perigoso num pipeline financeiro/auditado?
# =============================================================================
from __future__ import annotations
from dataclasses import dataclass
from typing import Callable, Optional


class RuleNotApplicable(Exception):
    """Nenhuma versão da regra cobre o period_id pedido."""


class RuleAmbiguous(Exception):
    """Mais de uma versão da regra cobre o period_id pedido (janelas sobrepostas)."""


# ----------------------------- helpers de tempo ------------------------------
# Jan/2024 = period_id 1. FY Y, mês m (1..12) -> (Y-2024)*12 + m.
BASE_FY = 2024


def fy_first_period(fy: int) -> int:
    """period_id de Janeiro do ano fiscal fy. Ex.: 2026 -> 25."""
    return (fy - BASE_FY) * 12 + 1


def fy_last_period(fy: int) -> int:
    """period_id de Dezembro do ano fiscal fy. Ex.: 2026 -> 36."""
    return (fy - BASE_FY) * 12 + 12


def fy_from_period(period_id: int) -> int:
    """Ano fiscal de um period_id. Ex.: 25 -> 2026, 37 -> 2027."""
    return BASE_FY + (period_id - 1) // 12


# ----------------------------- registro --------------------------------------
@dataclass
class RegisteredRule:
    code: str
    version: str
    fn: Callable
    from_period_id: int
    until_period_id: Optional[int]   # None = aberto (sem sunset)
    meta: dict


RULES_REGISTRY: dict[str, list[RegisteredRule]] = {}


def register(*, code, version,
             applies_from_fy=None, applies_until_fy=None,
             applies_from_period_id=None, applies_until_period_id=None,
             **meta):
    """
    Decorator que registra uma versão de regra. Normaliza TODA janela para
    (from_period_id, until_period_id). Bounds explícitos em period_id têm
    precedência sobre o açúcar de FY.
    """
    if applies_from_period_id is not None:
        frm = applies_from_period_id
    elif applies_from_fy is not None:
        frm = fy_first_period(applies_from_fy)
    else:
        raise ValueError(f"{code}/{version}: faltou bound inferior (from_fy ou from_period_id)")

    if applies_until_period_id is not None:
        until = applies_until_period_id
    elif applies_until_fy is not None:
        until = fy_last_period(applies_until_fy)
    else:
        until = None  # aberto

    def decorator(fn):
        RULES_REGISTRY.setdefault(code, []).append(
            RegisteredRule(code=code, version=version, fn=fn,
                           from_period_id=frm, until_period_id=until, meta=meta)
        )
        return fn
    return decorator


# ----------------------------- resolver --------------------------------------
def resolve_rule(code: str, period_id: int) -> RegisteredRule:
    """
    Retorna a ÚNICA versão de `code` cuja janela [from, until] contém period_id.

    Regras:
      - until_period_id None significa janela aberta (vale para todo period_id >= from).
      - 0 candidatos  -> RuleNotApplicable
      - >1 candidatos -> RuleAmbiguous (mostre as versões conflitantes na mensagem)

    TODO: IMPLEMENTE ESTA FUNÇÃO.
    """
    candidates = [
        rule for rule in RULES_REGISTRY.get(code, [])
        if rule.from_period_id <= period_id
        and (rule.until_period_id is None or period_id <= rule.until_period_id)
    ]

    if not candidates:
        raise RuleNotApplicable(f"{code}: nenhuma versao cobre period_id={period_id}")

    if len(candidates) > 1:
        versions = ", ".join(
            f"{rule.version}[{rule.from_period_id},{rule.until_period_id or 'open'}]"
            for rule in candidates
        )
        raise RuleAmbiguous(
            f"{code}: period_id={period_id} coberto por multiplas versoes: {versions}"
        )

    return candidates[0]


def apply_rule(code: str, df, *, period_id: int):
    """Aplica a versão resolvida. Retorna (resultado_da_fn, version_tag)."""
    rule = resolve_rule(code, period_id)
    out = rule.fn(df)
    return out, f"{rule.code}-{rule.version}"
