# RESPOSTAS - Miguel

## Premissas gerais

- Uso `pytest + polars` como validacao local automatizada para validar os contratos funcionais dos CSVs de entrega.
- O codigo entregue nas tarefas continua sendo escrito em estilo PySpark/Delta quando o enunciado pede.
- Quando uma premissa afeta regra de negocio ou arquitetura, ela fica documentada explicitamente.

## Tarefa 1 - Idempotencia

### Bugs encontrados

| Bug | Onde | Causa-raiz | Impacto | Correcao |
|---|---|---|---|---|
| Periodo novo duplica em rerun | ramo `status is None` | Faz `append` e retorna sem `mark_processed` | O periodo continua parecendo novo e pode ser inserido de novo | Usar DELETE+INSERT por periodo e marcar processado |
| MERGE falha com multiplos matches | condicao do `merge` | Join usa apenas `location_id` e `period_id`, faltando `kpi_id` | Varios KPIs da mesma BU/periodo casam o mesmo target | Para MERGE, usar grao completo; para este fato, preferir DELETE+INSERT |
| Linhas fantasmas permanecem | ramo `status is False` | MERGE atualiza/insere, mas nao remove linhas que sumiram do staging | KPIs descontinuados continuam na fact | Deletar o periodo inteiro e reinserir o snapshot completo |
| Freeze precisa bloquear escrita | controle `status=true` | Periodos congelados representam historico auditado | Risco de reprocessar historico fechado | Skip imediato quando `status is True` |

### Por que overwrite da tabela inteira e perigoso

`mode("overwrite")` na tabela inteira pode apagar periodos vizinhos, destruir historico auditado, quebrar dashboards durante a janela de escrita e transformar um reprocessamento pequeno em operacao de alto impacto. Aqui a unidade segura de reprocessamento e o `period_id`, protegido por `control_period`.

### MERGE vs DELETE+INSERT

Eu usaria `DELETE+INSERT` quando o staging do periodo e um snapshot completo e linhas ausentes precisam desaparecer, como nesta fact. Usaria `MERGE INTO` quando a fonte e incremental/upsert real e a ausencia de uma chave no source nao significa delecao. Se usar MERGE para fato de KPI, a condicao precisa respeitar o grao completo `(location_id, period_id, kpi_id)`.

### Antes x depois

| Metrica | Antes | Depois |
|---|---:|---:|
| Periodo 25 | 112 linhas | 112 linhas, intocado |
| Periodo 26 | 118 linhas | 112 linhas |
| Fantasmas no periodo 26 | 6 | 0 |
| Duplicadas no grao natural | 0 | 0 |
| Periodo 27 | 0 linhas | 112 linhas |

### Validacao

```text
python -m pytest -q
..                                                                       [100%]
```

## Tarefa 2 - Scoring

### Sintoma 1: KPIs de custo premiavam as piores BUs

- **Trecho culpado:** ranking de actuals usava `w_ac_desc` para `kpi_rule = 1` e `w_ac_asc` para os demais.
- **Por que esta errado:** `kpi_rule = 1` significa "menor e melhor"; portanto o melhor actual e o menor `AC`, nao o maior.
- **Impacto em producao:** BUs com pior custo poderiam receber `MAX_SCORE` por TOP-3, distorcendo ranking executivo e incentivos.
- **Correcao:** `kpi_rule = 1` usa `AC ASC`; `kpi_rule = 2` usa `AC DESC`.

### Sintoma 2: `LY = 0` gerava Infinity ou quebra

- **Trecho culpado:** calculo de `pct_improvement` dividia por `abs(LY)` sem proteger `LY = 0`.
- **Por que esta errado:** melhoria percentual contra base zero nao e definida.
- **Impacto em producao:** o pipeline poderia quebrar ou gerar `Infinity`, contaminando ranking e score.
- **Correcao:** quando `LY` e `0` ou `NULL`, `pct_improvement` fica `NULL`; a linha permanece no resultado e fica no fim do ranking de improvement.

### Sintoma 3: improvement premiava quem piorou

- **Trechos culpados:** para `kpi_rule = 1`, `pct_improvement` usava o mesmo sinal de KPI "maior e melhor"; alem disso, `rank_improvement` ordenava `pct_improvement ASC`.
- **Por que esta errado:** o briefing define que positivo sempre significa melhora e que maior melhoria deve ser rank 1.
- **Impacto em producao:** BUs que pioraram vs LY recebiam score proporcional alto.
- **Correcao:** para `kpi_rule = 1`, usar `(LY - AC) / abs(LY) * 100`; para `kpi_rule = 2`, usar `(AC - LY) / abs(LY) * 100`; ordenar improvement por `DESC NULLS LAST`.

### Clamp removido

- **Trecho:** score proporcional usava apenas `greatest(0, ...)`.
- **Risco:** com as constantes atuais, `rank_improvement = 1` gera exatamente `MAX_SCORE`, mas uma mudanca futura em `TOTAL_BUS`, `SCORE_STEP`, ranking ou regra de empate poderia gerar valor acima de `MAX_SCORE`.
- **Correcao:** aplicar `least(MAX_SCORE, greatest(0, ...))`.

### Teste minimo que pegaria o bug #1

Fixture com 4 BUs, 1 KPI, 1 periodo, `kpi_rule = 1`:

| location_id | AC | LY |
|---:|---:|---:|
| 1 | 10 | 12 |
| 2 | 20 | 18 |
| 3 | 30 | 29 |
| 4 | 40 | 35 |

Resultado esperado: location 1, 2 e 3 ficam no TOP-3 por `AC ASC`; location 4 nao recebe `MAX_SCORE`.

### Validacao

```text
python -m pytest -q
...                                                                      [100%]
```

Conferencia do KPI de custo `102`:

```text
kpi102_top3 [(7, 10.0, 1, 31.25), (10, 11.0, 2, 31.25), (13, 12.0, 3, 31.25)]
```

## Tarefa 3 - Consolidacao

### O que parametrizei

- `domain` via widget: `alpha`, `beta`, `gamma`.
- Nivel geografico: `site`, `hub`, `region`.
- Tabela Silver de entrada.
- Tabela auxiliar de scope.
- Prefixo das colunas auxiliares: `alpha_`, `beta_`, `gamma_`.
- Tabela Gold de destino.

### O que ficou comum

- Leitura de Silver ja tipado/limpo.
- Filtro da aux vigente (`valid = true` e `end_date_fmt is null`).
- Normalizacao da aux para nomes canonicos (`kpi_int`, `kpi_sust`, `kpi_exc_hurdle` etc.).
- Join por `location_id` e `kpi_id`.
- Verificacao de unicidade no grao `(location_id, period_id, kpi_id)`.
- Escrita idempotente `DELETE period_id + INSERT`.
- Bloqueio por `control_period.status = true`.

### Estrategia de paridade antes de desligar os originais

Rodaria os notebooks antigos e o notebook novo em paralelo por dominio e periodo, escrevendo a saida nova em tabelas shadow. A reconciliacao teria comparacao de contagem por periodo/KPI/location, anti-join nos dois sentidos pelo grao natural e checksums de metricas numericas e colunas de regra. O criterio objetivo de corte: zero diferenca de chaves, zero diferenca fora de tolerancia numerica definida e mesma contagem por dominio por pelo menos dois ciclos de fechamento.

### Riscos e mitigacao

- Um bug comum pode afetar os tres dominios; mitigo com rollout por dominio e feature flag/tabela shadow.
- Configuracao errada pode apontar para tabela/prefixo incorreto; mitigo validando `DOMAIN_CONFIG` e checando schema esperado antes de rodar.
- Parametrizacao pode esconder regra especifica de dominio; mitigo exigindo que divergencias novas sejam declaradas em config ou registry, nao em `if` espalhado.

## Tarefa 4 - Cast/DQ no Bronze

### Por que mover cast para Bronze reduz risco e custo

- Reduz risco porque todas as facts passam a consumir um contrato tipado unico; nao ha seis notebooks repetindo `replace(",", ".")` e cast com pequenas variacoes.
- Reduz custo porque a limpeza roda uma vez no ingest, e nao todo mes em cada notebook Gold.
- Tambem antecipa falhas: KPI/location invalido aparece no controle de DQ antes de chegar em regra de negocio.

### HALT vs WARN

Meu criterio: gate e **HALT** quando continuar pode corromper historico, violar auditoria ou produzir fato estruturalmente errado. Gate e **WARN** quando o problema e isolavel em linhas especificas, diagnosticavel, e o restante do lote continua confiavel.

- QG-B location lookup e WARN: linhas sem location valida sao excluidas e exportadas para `nan_location`, mas o restante do lote segue.
- QG-C period freeze e HALT: se o periodo esta congelado, escrever nele viola protecao de historico auditado.
- Numeric invalid e WARN com quarentena: preservo o valor original em `invalid_numeric.csv` e nao deixo a linha seguir para Silver.

### Chave do MERGE idempotente do Bronze

A chave do Bronze e `(source_file, line_number)`, porque o Bronze representa linhas do arquivo cru landed. Essa chave permite reprocessar o mesmo arquivo sem duplicar e preserva rastreabilidade ate a origem.

### Entregaveis e contagens

| Arquivo | Contagem | Observacao |
|---|---:|---|
| `entregas/kpi_orphans.csv` | 3 | KPI sem match em `dim_kpi` |
| `entregas/nan_location.csv` | 4 | location sem match valido |
| `entregas/invalid_numeric.csv` | 3 | valores de `AC` invalidos preservados em quarentena |
| `entregas/brz_planning_export.csv` | 172 | linhas limpas que seguem para Silver |

### Tratamento de `AC` nao numerico

Nao converti para `NULL` nem deixei propagar. Preservei o valor original em `invalid_numeric.csv` e exclui a linha do Bronze limpo que segue para Silver. Isso evita mascarar erro de origem e mantem Silver/Gold confiando no contrato tipado do Bronze.

### Validacao

```text
python -m pytest -q
...                                                                      [100%]
```

Em producao, os resultados dos gates seriam persistidos em `opx_ctrl.control_dq`, com `run_id`, dominio, gate, severidade, quantidade afetada e caminho do diagnostico.

## Tarefa 5 - Rules registry

### Implementacao

- `resolve_rule(code, period_id)` filtra as regras registradas cujo intervalo fechado `[from_period_id, until_period_id]` cobre o periodo.
- `until_period_id = None` e tratado como janela aberta.
- Zero candidatas levanta `RuleNotApplicable`.
- Mais de uma candidata levanta `RuleAmbiguous`, com versoes conflitantes na mensagem.
- Exatamente uma candidata retorna a regra aplicavel.

### Testes adicionados

- Gap de um mes entre versoes: periodo 30 sem regra entre v1 ate 29 e v2 a partir de 31.
- Precedencia de bounds explicitos sobre FY sugar: mesmo informando FY 2026 inteiro, `applies_from_period_id=27` e `applies_until_period_id=28` limitam a janela real.

### Por que escolha silenciosa e perigosa

Em pipeline auditado, escolher a primeira ou ultima regra que casar mascara erro de configuracao. Se duas versoes cobrem o mesmo periodo, o resultado financeiro pode mudar dependendo da ordem de registro do codigo, nao de uma decisao de negocio. Se nenhuma versao cobre o periodo, aplicar fallback implicito cria dado sem regra valida. Por isso o correto e falhar explicitamente com `RuleAmbiguous` ou `RuleNotApplicable`.

### Validacao

```text
python -m pytest -q tarefas\tarefa_5_rules_registry
............                                                             [100%]
```

## Tarefa 6 - Arquitetura

### Q1

Uma fact longeva evita recriar dashboards e jobs todo FY e permite analise historica continua com um unico contrato (`period_id`). Tambem simplifica governanca: uma tabela, uma lineage, uma politica de acesso. Os riscos sao crescimento indefinido e maior blast radius de escrita errada. Protejo FYs anteriores com `control_period.status=true`, bloqueando reprocessamento sem acao explicita. Para performance, usaria particionamento/Z-order por `period_id`/dominio quando fizer sentido, `OPTIMIZE` incremental e `VACUUM` com retencao compativel com auditoria.

### Q2

Cast e DQ no Bronze reduzem duplicacao e impedem que cada fact interprete o raw de um jeito. HALT vale quando seguir corrompe historico ou contrato estrutural, como freeze de periodo. WARN vale quando o erro e isolavel e diagnosticavel, como location sem match: a linha e excluida e registrada. Hoje o left join de location deixa `location_id` nulo; depois filtros ou joins internos fazem a linha sumir sem rastro.

### Q3

Dois jobs no mesmo `period_id` podem intercalar DELETE e INSERT, causando perda, duplicidade ou ultima escrita vencendo sem controle. Delta ajuda com transacoes ACID e optimistic concurrency, mas ainda preciso de lock logico por `(domain, period_id)`/run no control plane ou job concurrency control. Uso MERGE quando a fonte e incremental e ausencia nao significa delecao; uso DELETE+INSERT quando a fonte e snapshot completo do periodo e ausencias precisam remover fantasmas.

### Q4

Eu faria corte incremental: criar novas tabelas `opx_*`, rodar em paralelo, criar views de alias com os nomes antigos apontando primeiro para antigas e depois para novas, dominio por dominio. Antes da virada, reconciliaria contagens, anti-joins e checksums por periodo. Rollback objetivo: se diferenca de chave ou metrica passar tolerancia, a view alias volta para a tabela antiga e o job novo fica em shadow ate corrigir.

### Q5

Com `_rule_version` e `_run_id` na fact, eu encontro a linha e sei qual regra gerou o valor. Com `_run_id`, consulto `opx_ctrl.control_run` para saber quando rodou, quem disparou e status; `log_event` detalha passos e DQ. Isso e melhor que Excel separado porque a auditoria fica acoplada ao dado produzido, versionada por linha e consultavel, sem depender de documento manual possivelmente desatualizado.
