# Dados de amostra — dicionário

Dataset pequeno-mas-não-trivial, **determinístico** e **100% fictício** (nenhuma empresa, programa,
local ou KPI reais) para você executar/validar as tarefas e produzir **arquivos de entrega**.
Tudo em CSV (UTF-8), legível por qualquer engine (pandas, PySpark local, DuckDB, etc.).

> A pasta `_gabarito_dados/` é do AVALIADOR. **Não abra** se você é candidato — contém as saídas
> esperadas e estragaria o exercício.

Para regenerar do zero: `py _gerar_dados.py`

## Mundo fictício (vocabulário)
- Plataforma **OPX** (Operations Performance eXcellence), ecossistema `opx_*`.
- Domínios que diferem só pelo nível geográfico: **alpha** (site), **beta** (hub), **gamma** (region).
- Programa de scoring **"Scorecard"**: ranqueia **14 unidades** (`location01`..`location14`, `location_id` 1..14).
- KPIs: ids 101..108 (códigos `KPI-01`..`KPI-08`); especiais 9001/9002/9003 (`SPK-01..03`).

## Proveniência — qual arquivo alimenta qual tarefa

| Arquivo | Alimenta | Papel |
|---|---|---|
| `dim/dim_kpi.csv` | Tarefas 2, 4 | Dimensão de KPIs (12 linhas): `kpi_id, kpi_code, kpi_name, program, kpi_rule` (1=menor melhor, 2=maior melhor) |
| `dim/dim_locations.csv` | Tarefa 4 | Dimensão de locais: `location_id, location_name, location_id_src, scope, location_type, valid_flag` |
| `raw/planning_export_raw.csv` | **Tarefa 4** | Export cru do "Planning System" (~182 linhas): tudo string, **vírgula decimal**. Insumo do Bronze. |
| `manual/manual_kpi.csv` | Tarefa 3 | Fonte manual (já tabular): `location_id, period_id, kpi_id, kpi_rule, AC, BU, LY` |
| `control/control_period.csv` | **Tarefa 1**, freeze | Estado por `(period_id, domain)`: `status` true=sincronizado/congelado, false=pendente refresh |
| `task1/staging_scores.csv` | **Tarefa 1** | Scores computados, 14 unidades × 8 KPIs × períodos 25/26/27 (**336 linhas**) |
| `task1/fact_current_state.csv` | **Tarefa 1** | "Foto" da fato (**230 linhas**): período 25 sincronizado, 26 com linhas obsoletas + **fantasmas enterradas**, 27 ausente |
| `task2/kpi_scoring_input.csv` | **Tarefa 2** | Entrada de scoring: 14 unidades × 8 KPIs × 2 períodos (**224 linhas**), mistura `kpi_rule` 1 e 2 |

## Convenções
- `period_id`: inteiro monotônico, **Jan/2024 = 1**. Logo Jan/2026 = 25, Fev = 26, Mar = 27.
- Grão dos fatos de KPI: `(location_id, period_id, kpi_id)`.
- Decimais no `raw/` vêm com **vírgula**; no resto, com ponto. Campo vazio = NULL.

> Os arquivos têm volume de propósito (centenas de linhas): não dá pra "olhar e resolver". As armadilhas
> (empates, LY=0, linhas obsoletas/fantasma) estão **enterradas** sem rótulo — você as encontra pela lógica
> (anti-join, agregação, ranking), não grepando.

## O que você entrega (detalhe em cada tarefa)
- **Tarefa 1** → `entregas/fact_final_state.csv` + nota de duplicadas/fantasma antes×depois.
- **Tarefa 2** → `entregas/fact_scores_period25.csv` com os scores corrigidos.
- **Tarefa 4** → `entregas/kpi_orphans.csv`, `entregas/nan_location.csv` e o extrato Bronze limpo.

> Você **não precisa** de Databricks. O volume é pequeno: dá pra prototipar em pandas/PySpark-local/DuckDB
> e gerar os CSVs de entrega. O CÓDIGO que você entrega, porém, deve ser PySpark/Delta idiomático.
