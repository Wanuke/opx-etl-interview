# Prova Técnica — Engenheiro(a) de Dados Sênior
## Plataforma OPX (`opx_*`) · Pipeline ETL Databricks

**Avaliador:** Marcelo Leite — marcelo.teart@gmail.com

> Cenário **fictício** para fins de avaliação. "OPX" é uma plataforma de analytics de operações
> imaginária; nomes de programas, locais e KPIs são todos inventados. O objetivo não é "decorar
> PySpark", e sim **ler código denso de produção, achar o que está errado, e migrar/refatorar com
> segurança** — o trabalho de reorganizar a arquitetura ETL (medallion + append-only + control plane).

---

## Para quem é
Candidato(a) a **Engenheiro(a) de Dados Sênior** que vai atuar no projeto de **migração e ajuste** do
ecossistema `opx_*` (~70 notebooks Databricks, PySpark + Delta) para a nova arquitetura em camadas.

## Duração
**2h a 4h.** É proposital que seja longa: queremos ver decisões de engenharia, não velocidade. Se faltar
tempo, **priorize qualidade nas Tarefas 1, 2 e 5** (marcadas `[CORE]`) e deixe as demais como esboço comentado.

## Formato
- Trabalho com **arquivos reais** (estilo célula de notebook Databricks) em `tarefas/`.
- Você **edita os arquivos** e/ou escreve respostas em markdown. Entregue tudo num zip ou repositório.
- A Tarefa 5 é **100% Python puro e roda localmente** (`pytest`) — não precisa de cluster.
- As demais são PySpark/Delta: como você provavelmente **não terá um Databricks à mão**, avaliamos o
  **código corrigido + o raciocínio escrito**, não a execução. Comente suas hipóteses.

## O que você pode usar
Documentação oficial (Spark, Delta), suas anotações, IDE, linters. Pode usar IA como ferramenta, **mas**
todo trecho que você entregar precisa estar **revisado e defensável numa conversa** — na etapa seguinte
faremos perguntas ao vivo sobre suas escolhas.

## Dados de amostra
A pasta **`dados/`** tem um dataset sintético pequeno e coerente (CSV) para você **executar e validar** as
tarefas de verdade — e gerar **arquivos de entrega**. Leia `dados/README_dados.md` (dicionário + proveniência).
O volume é pequeno de propósito: dá pra prototipar em pandas/PySpark-local/DuckDB sem precisar de Databricks.
> Não abra `dados/_gabarito_dados/` — é do avaliador.

## Entregáveis
1. Arquivos das tarefas editados (código corrigido / novos notebooks).
2. **Arquivos de saída** em `entregas/` (você cria a pasta):
   - Tarefa 1 → `entregas/fact_final_state.csv`
   - Tarefa 2 → `entregas/fact_scores_period25.csv`
   - Tarefa 4 → `entregas/kpi_orphans.csv`, `entregas/nan_location.csv`, `entregas/brz_planning_export.csv`
3. Um arquivo `RESPOSTAS.md` com:
   - Para cada bug encontrado: **onde está, por que está errado, qual o impacto em produção, como você corrigiu**.
   - As **contagens** pedidas (órfãos, nan_location, duplicados/fantasmas antes×depois).
   - Respostas dissertativas da Tarefa 6.
   - Qualquer premissa que você assumiu.

## Como começar
1. Leia **`00_briefing_arquitetura.md`** (contexto do domínio + arquitetura-alvo — necessário p/ várias tarefas).
2. Faça as tarefas na ordem que preferir. Sugestão: 5 → 2 → 1 → 4 → 3 → 6.

## Como você será avaliado (visão geral)
| Eixo | Peso |
|---|---|
| Correção (acha o bug certo, conserta de verdade, sem efeito colateral) | 35% |
| Idempotência / segurança de reprocessamento | 20% |
| Qualidade de refatoração e aderência à nova arquitetura | 20% |
| Tratamento de edge cases (nulos, divisão por zero, grão, freeze, concorrência) | 15% |
| Clareza de comunicação técnica (RESPOSTAS.md) | 10% |

Boa prova.
