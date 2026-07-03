# TAREFA 6 — Defesa de arquitetura (dissertativa)  ·  tempo sugerido: 30 min

Responda no `RESPOSTAS.md`. Queremos **julgamento de engenharia**, não decoreba. Respostas curtas e densas (3–8 linhas cada). Cite trade-offs; "depende" só vale com o critério do "depende".

### Q1 — Append-only vs tabela por ano fiscal
A migração propõe **uma** `fact_alpha_kpi` longeva (sem sufixo `_2026`), com `period_id` discriminando o tempo, em vez de criar `fact_alpha_kpi_2026`, `_2027`, etc. todo ano.
- Dê **2 vantagens concretas** e **2 riscos/custos reais** dessa decisão.
- Como você protege os dados de FY anteriores de serem reescritos por engano? (relacione com `control_period`).
- O que muda na estratégia de `OPTIMIZE`/`VACUUM`/particionamento quando a fact "cresce para sempre"?

### Q2 — Cast e DQ no Bronze
Por que mover cast + limpeza + quality gates para o Bronze (em vez de cada notebook de fact fazer o seu)?
- Qual o **critério** para um Quality Gate ser **HALT** (bloqueia o run) vs **WARN** (segue, mas registra)? Dê um exemplo de cada do pipeline.
- Que problema de **silent data loss** o gate de location lookup (QG-B) resolve, e por que hoje ele "some"?

### Q3 — Idempotência sob concorrência
O padrão de escrita é `DELETE WHERE period_id = p` seguido de `INSERT`. Dois cenários:
- (a) Dois Jobs disparam o **mesmo** `period_id` ao mesmo tempo. O que pode dar errado entre o DELETE e o INSERT? Como você torna isso seguro? (cite o mecanismo do Delta que ajuda e suas limitações).
- (b) Quando você escolheria `MERGE INTO` em vez de `DELETE+INSERT` para um fato, e vice-versa? Dê o critério.

### Q4 — Estratégia de migração com zero downtime
Você precisa migrar ~70 notebooks e renomear tabelas (`analytics_2026.new_fact_alpha_kpi_2026` → `opx_gold.fact_alpha_kpi`) sem quebrar os ~20 dashboards de BI que consomem os nomes antigos.
- Descreva um plano de corte **incremental e reversível** (não "big bang").
- Onde entram **views de alias**? Como você valida paridade antes de virar a chave? Qual seu critério objetivo de rollback?

### Q5 — `_rule_version` e auditoria (opcional, conta como bônus)
Na nova arquitetura, cada linha de fato carrega `_rule_version` (ex.: `"BR-19-v1"`) e `_run_id`. Não existe "tabela de auditoria" dedicada.
- Explique como você responde "qual versão da regra BR-19 produziu esta linha, em que run, disparado por quem?" usando só as tabelas que o pipeline já escreve.
- Por que isso é melhor que manter o `ETL_Rules_Documentation.xlsx` à parte?
