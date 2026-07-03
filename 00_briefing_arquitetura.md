# Briefing — Arquitetura ETL da Plataforma OPX (`opx_*`)

> Cenário **fictício**. Leia antes de começar. Resume o **estado atual**, a **arquitetura-alvo da migração**
> e os **conceitos-chave** que as tarefas cobram.

---

## 1. O que é o pipeline
A plataforma **OPX** (Operations Performance eXcellence) calcula **KPIs e Means** de programas de excelência
operacional. Fontes: exports do **Planning System** (CSV), **Survey Portal**, **Config Workbook** (XLSX) e
**planilhas manuais**. Saída: tabelas `fact_*` / `mart_*` em Delta, consumidas por dashboards, write-back no
Planning System e relatórios executivos.

Existem vários **domínios**. Três deles — **alpha**, **beta** e **gamma** — têm a mesma forma de pipeline e
diferem apenas pelo **nível geográfico** (site / hub / region). Há ainda um programa de **scoring** chamado
**Scorecard**, que ranqueia **14 unidades**.

## 2. Estado atual (o problema)
- ~70 notebooks ativos espalhados em 6 pastas-raiz, **sem convenção de nome unificada**.
- Prefixos misturados sem critério: `brz_`, `slv_`, `gld_`, `fact_`, `nlz_`, `snap_`.
- **Linhagem implícita** (só se descobre lendo o código).
- alpha/beta/gamma têm ~5 notebooks cada que **diferem só pelo domínio e nível geográfico** — duplicação massiva.
- Cast de tipos e limpeza (vírgula→ponto) **repetidos em todo notebook de fact**, rodando todo mês.
- Sem tabelas de controle compartilhadas; logs viram `print()`.
- Hack `sys.path.append('/Workspace/Repos/...')` no topo dos notebooks.

## 3. Arquitetura-alvo (a migração)
Medallion de 5 camadas + control plane. **Não reescreve regra de negócio** — reorganiza.

| Camada | Prefixo | Schema | Responsabilidade | Idempotência |
|---|---|---|---|---|
| L0 LAND | `raw_` | DBFS | Arquivo cru preservado, append-only | append |
| L1 BRONZE | `brz_` | `opx_bronze` | **Cast + limpeza + Quality Gates (DQ)** acontecem AQUI | MERGE por `(source_file, line_number)` |
| L2 SILVER | `nlz_` | `opx_silver` | Só **transforms** (joins, filtros, dedup). Sem cast, sem DQ. | DELETE por `period_id` + INSERT |
| L3 GOLD | `fact_` | `opx_gold` | Aplica regras de negócio (BR), calcula scores/results | **DELETE por `period_id` + INSERT** (padrão Scorecard) |
| L4 MART | `mart_` | `opx_mart` | Consolidação cross-domain | DELETE por `period_id` + INSERT |
| CTRL | `control_`/`log_` | `opx_ctrl` | Event sourcing de runs, períodos, DQ, eventos | append puro |

### Três compromissos arquiteturais da migração
1. **DQ + cast + limpeza no Bronze** (no ingest). Silver/Gold confiam nos inputs e viram transforms determinísticos.
2. **Facts append-only**: uma tabela longeva por métrica (`fact_alpha_kpi`), **sem sufixo `_2026`**. `period_id`
   discrimina o tempo. Escrita via padrão Scorecard (delete-by-period + reinsert).
3. **Notebooks parametrizados**: alpha/beta/gamma viram **um** notebook com widget `domain`. Os vários "means" viram um só.

### Control plane (`opx_ctrl`)
- `control_run` — 1 linha por execução de fluxo (run_id, quem disparou, status, started/finished).
- `control_period` — freeze + flag de reprocesso por `(period_id, domain)`. `status=true` = processado/congelado.
- `control_dq` — 1 linha por Quality Gate executado.
- `log_event` — eventos granulares por passo.

## 4. Conceitos-chave que as tarefas usam

### 4.1 `period_id` (a chave universal do tempo)
Inteiro monotônico: **Jan/2024 = 1**, Fev/2024 = 2, … → **Jan/2026 = 25**, Dez/2026 = 36, Jan/2027 = 37.
`fy_from_period(p)` deriva o ano fiscal. Toda linha de toda camada carrega `period_id`.

### 4.2 Padrão Scorecard de escrita idempotente (o coração da idempotência)
Reprocessar um período = **deletar as linhas daquele `period_id` e reinserir** — nunca overwrite cego da tabela
inteira, nunca append sem deletar antes.
```python
DeltaTable.forName(spark, TARGET).delete(F.col("period_id") == p)
df_period.write.mode("append").saveAsTable(TARGET)
# só depois marca o controle:
mark_processed(domain=DOMAIN, period_id=p, run_id=RUN_ID)  # control_period.status = true
```
O **grão** (a chave natural) de um fato de KPI é `(location_id, period_id, kpi_id)`. Qualquer MERGE/dedup tem
que respeitar esse grão inteiro.

### 4.3 Freeze (`control_period.status`)
Se `status=true` para `(period_id, domain)`, a escrita daquele período é **bloqueada** (protege histórico
auditado). Reprocessar exige ação explícita do operador: `status=false`, rerun.

### 4.4 Scoring Scorecard (kpi_rule e direção)
- `kpi_rule = 1` → "**menor é melhor**" (rank por AC **ascendente**).
- `kpi_rule = 2` → "**maior é melhor**" (rank por AC **descendente**).
- `pct_improvement` é **sign-adjusted**: positivo **sempre** significa "melhorou vs LY", independente da direção do KPI.
- Score final: se `rank_ac <= 3` (TOP-3 em actuals) → `MAX_SCORE` (`scoring_rule_used = 'TOP3_AC'`); senão, score
  proporcional pelo `rank_improvement` (`'IMPROVEMENT_RANK'`).

### 4.5 Rules registry (substitui a planilha de regras)
Cada BR/NR vira uma função pura registrada com `@register(code, version, applies_from_fy/until_fy, ...)`. O
`apply_rule(code, df, fy=...)` resolve **qual versão** roda para aquele período. Suporta janelas **sub-FY**
(`applies_from_period_id`/`applies_until_period_id`). Overlap → erro `RuleAmbiguous`; gap → `RuleNotApplicable`.
**Nunca** escolha silenciosa.

---

> Tudo que você precisa para resolver as tarefas está aqui ou no enunciado de cada uma. Onde faltar informação,
> **assuma e documente a premissa**.
