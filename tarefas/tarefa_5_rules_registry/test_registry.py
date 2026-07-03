# =============================================================================
# Especificação executável da Tarefa 5. Implemente resolve_rule() em registry.py
# até `pytest -q` ficar 100% verde. NÃO altere os testes existentes (só ADICIONE
# os seus, no fim, na seção indicada).
# =============================================================================
import pytest
from registry import (
    register, resolve_rule, apply_rule,
    RULES_REGISTRY, RuleNotApplicable, RuleAmbiguous,
    fy_first_period, fy_last_period, fy_from_period,
)


@pytest.fixture(autouse=True)
def clean_registry():
    RULES_REGISTRY.clear()
    yield
    RULES_REGISTRY.clear()


# ---------------------------- helpers de tempo -------------------------------
def test_period_math():
    assert fy_first_period(2024) == 1
    assert fy_first_period(2026) == 25
    assert fy_last_period(2026) == 36
    assert fy_first_period(2027) == 37
    assert fy_from_period(25) == 2026
    assert fy_from_period(36) == 2026
    assert fy_from_period(37) == 2027


# ---------------------------- cenário canônico -------------------------------
def _setup_br19():
    """BR-19 v1 (FY2025..FY2026) e v2 (FY2027..aberto) — caso do briefing."""
    @register(code="BR-19", version="v1", applies_from_fy=2025, applies_until_fy=2026)
    def v1(df): return f"v1({df})"

    @register(code="BR-19", version="v2", applies_from_fy=2027)
    def v2(df): return f"v2({df})"


def test_resolve_fy_window_v1():
    _setup_br19()
    assert resolve_rule("BR-19", 25).version == "v1"   # Jan/2026
    assert resolve_rule("BR-19", 36).version == "v1"   # Dez/2026 (borda)


def test_resolve_open_window_v2():
    _setup_br19()
    assert resolve_rule("BR-19", 37).version == "v2"   # Jan/2027 (borda)
    assert resolve_rule("BR-19", 999).version == "v2"  # janela aberta


def test_not_applicable_before_any_window():
    _setup_br19()
    with pytest.raises(RuleNotApplicable):
        resolve_rule("BR-19", 12)   # Dez/2024, antes de qualquer versão


def test_unknown_code_is_not_applicable():
    _setup_br19()
    with pytest.raises(RuleNotApplicable):
        resolve_rule("BR-XX", 25)


def test_apply_rule_returns_version_tag():
    _setup_br19()
    out, tag = apply_rule("BR-19", "df", period_id=25)
    assert out == "v1(df)"
    assert tag == "BR-19-v1"
    _, tag2 = apply_rule("BR-19", "df", period_id=37)
    assert tag2 == "BR-19-v2"


# ---------------------------- janelas sub-FY ---------------------------------
def test_sub_fy_window_explicit_period_bounds():
    # exemção temporária Jan..Mai/2026 (period_id 25..29)
    @register(code="BR-24", version="v1-exemption",
              applies_from_period_id=25, applies_until_period_id=29)
    def exemption(df): return "exempt"

    @register(code="BR-24", version="v2-standard", applies_from_period_id=30)
    def standard(df): return "standard"

    assert resolve_rule("BR-24", 25).version == "v1-exemption"
    assert resolve_rule("BR-24", 29).version == "v1-exemption"   # borda fim
    assert resolve_rule("BR-24", 30).version == "v2-standard"    # borda início
    assert resolve_rule("BR-24", 34).version == "v2-standard"


def test_mixed_fy_and_period_bounds():
    # começa na borda de FY26, termina no meio do ano (period 29)
    @register(code="BR-30", version="v1",
              applies_from_fy=2026, applies_until_period_id=29)
    def v1(df): return "x"
    assert resolve_rule("BR-30", 25).version == "v1"
    assert resolve_rule("BR-30", 29).version == "v1"
    with pytest.raises(RuleNotApplicable):
        resolve_rule("BR-30", 30)


# ---------------------------- conflitos --------------------------------------
def test_overlap_raises_ambiguous():
    @register(code="BR-99", version="v1", applies_from_period_id=25, applies_until_period_id=29)
    def v1(df): return "a"
    @register(code="BR-99", version="v2", applies_from_period_id=28, applies_until_period_id=31)
    def v2(df): return "b"
    # períodos 28 e 29 estão nas duas janelas
    with pytest.raises(RuleAmbiguous):
        resolve_rule("BR-99", 28)
    with pytest.raises(RuleAmbiguous):
        resolve_rule("BR-99", 29)
    # fora da sobreposição resolve normalmente
    assert resolve_rule("BR-99", 25).version == "v1"
    assert resolve_rule("BR-99", 31).version == "v2"


def test_open_windows_overlap_is_ambiguous():
    @register(code="BR-77", version="a", applies_from_fy=2026)   # aberta a partir de 25
    def a(df): return "a"
    @register(code="BR-77", version="b", applies_from_fy=2027)   # aberta a partir de 37
    def b(df): return "b"
    assert resolve_rule("BR-77", 30).version == "a"
    with pytest.raises(RuleAmbiguous):
        resolve_rule("BR-77", 40)   # coberto por a (aberta) E b (aberta)


def test_one_month_gap_between_versions_is_not_applicable():
    @register(code="BR-GAP", version="v1", applies_from_period_id=25, applies_until_period_id=29)
    def v1(df): return "v1"

    @register(code="BR-GAP", version="v2", applies_from_period_id=31)
    def v2(df): return "v2"

    assert resolve_rule("BR-GAP", 29).version == "v1"
    with pytest.raises(RuleNotApplicable):
        resolve_rule("BR-GAP", 30)
    assert resolve_rule("BR-GAP", 31).version == "v2"


def test_explicit_period_bounds_take_precedence_over_fy_sugar():
    @register(
        code="BR-PRECEDENCE",
        version="v1",
        applies_from_fy=2026,
        applies_until_fy=2026,
        applies_from_period_id=27,
        applies_until_period_id=28,
    )
    def v1(df): return "v1"

    with pytest.raises(RuleNotApplicable):
        resolve_rule("BR-PRECEDENCE", 26)
    assert resolve_rule("BR-PRECEDENCE", 27).version == "v1"
    assert resolve_rule("BR-PRECEDENCE", 28).version == "v1"
    with pytest.raises(RuleNotApplicable):
        resolve_rule("BR-PRECEDENCE", 29)


# =============================================================================
# >>> ADICIONE SEUS TESTES ABAIXO (mínimo 2 casos novos) <<<
# =============================================================================
