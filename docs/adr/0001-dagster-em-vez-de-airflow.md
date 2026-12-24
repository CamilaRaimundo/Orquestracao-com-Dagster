# ADR 0001: Dagster em vez de Airflow para orquestrar o portfólio

- **Status:** aceito
- **Data:** 23/11/2026

## Contexto

As vagas de dados pedem orquestração: Airflow aparece em 45% das vagas de dados
pesquisadas (49% no Brasil), Dagster e Prefect bem menos. O portfólio precisa
mostrar orquestração que rode e seja testada, inclusive na máquina de quem
estuda, que é Windows.

## Opções

| Opção | A favor | Contra |
| --- | --- | --- |
| Airflow 3 | o mais pedido; versionamento de DAG e assets desde a 3.0 | não roda nativo no Windows (só em WSL ou contêiner); teste de DAG exige o ambiente completo |
| **Dagster** | orientado a asset, igual ao modelo mental do dbt; checagem de qualidade e de frescor nativas; roda e testa com `materialize` dentro do pytest | menos pedido nas vagas |
| Prefect | fluxo em Python simples | sem modelo de asset tão forte; menos pedido |

## Decisão

Dagster, com os assets do MIS de Recuperação de Crédito, Analytics Engineering e Propensão a Pagamento, checagens bloqueantes, frescor com prazo às 8h,
retry com espera crescente e agenda diária em horário de Brasília.

## Consequências

- O mesmo conceito de Airflow fica explicado no guia de estudo: asset ↔ Asset do
  Airflow 3, `asset_check` ↔ sensor/validação, `RetryPolicy` ↔ `retries` e
  `retry_exponential_backoff`, `ScheduleDefinition` ↔ `schedule` do DAG.
- Em entrevista que exige Airflow, a explicação é de conceito, não de sintaxe.
- Mudaria de ideia se a vaga-alvo usar Airflow em produção: o código de cada
  etapa é Python puro e já idempotente, então virar `@task` do Airflow é casca.
