# Orquestração com Dagster

[![CI](https://github.com/CamilaRaimundo/Orquestracao-com-Dagster/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/CamilaRaimundo/Orquestracao-com-Dagster/actions/workflows/ci.yml)

Parte do [Portfólio de Ciência de Dados](https://github.com/CamilaRaimundo/Portfolio-Ciencia-de-Dados) de Camila Pereira Raimundo. Site do projeto: [orquestracao-com-dagster.vercel.app](https://orquestracao-com-dagster.vercel.app).

Os pipelines do MIS de Recuperação de Crédito (cobrança), Analytics Engineering (warehouse dbt) e Propensão a Pagamento (modelo de propensão)
viram **assets** com dependência declarada, **checagens de qualidade que
bloqueiam** o que vem depois, **frescor**, **retry** e **agenda diária**.

> **Dados simulados**, os mesmos do MIS de Recuperação de Crédito, Analytics Engineering e Propensão a Pagamento.

![Com o limite de rejeição zerado, a checagem reprova e o modelo não roda; o warehouse, que não depende da carteira, segue.](docs/resultado.png)

## Por que este projeto existe

Pipeline que só roda na mão não é pipeline de produção. As vagas pedem
orquestração (Airflow, Dagster, Prefect) porque é ela que responde: quem roda o
quê, em que ordem, o que acontece quando falha e como saber que o dado está
velho. A escolha do Dagster está no [ADR 0001](docs/adr/0001-dagster-em-vez-de-airflow.md).

## O grafo

```mermaid
flowchart LR
    C[carteira_cobranca<br/>MIS de Recuperação de Crédito: bronze, silver, gold] --> M[modelo_propensao<br/>Propensão a Pagamento: treina sobre a gold do MIS de Recuperação de Crédito]
    W[warehouse_ecommerce<br/>Analytics Engineering: dbt build]
    C -. checagem bloqueante .-> R{rejeição<br/>até 5%?}
    M -. checagem bloqueante .-> G{modelo supera<br/>a regra?}
    W -. checagem de aviso .-> D{dbt sem aviso?}
```

O modelo treina **sobre a gold que o MIS de Recuperação de Crédito acabou de gravar**, e não sobre uma base
gerada à parte: a linhagem do painel até o modelo é real.

## Como cada falha é tratada

| Situação | O que acontece |
| --- | --- |
| Falha transitória (disco, banco ocupado) | retry: 2 tentativas, espera de 10 s crescendo exponencialmente |
| Rejeição na silver acima de 5% | a checagem falha e **bloqueia** o treino do modelo |
| Modelo não supera a regra da operação (IC 95% encosta no zero) | a checagem falha e bloqueia a promoção |
| Aviso do dbt (pagamento menor que o pedido) | aparece como aviso, não bloqueia |
| Às 8h, carteira ou warehouse sem atualizar desde as 6h | política de frescor marca o asset como atrasado (o "não rodou" do orquestrador) |

As três etapas são **idempotentes**: rodar de novo reescreve o resultado
inteiro, sem duplicar linha. É isso que torna o retry seguro.

O limite de rejeição vem do recurso `Limites` (padrão 5%), e não de constante
no código: a operação aperta ou afrouxa sem deploy.

## O que foi medido

`python -m orquestracao medir` roda o grafo inteiro duas vezes, com 8.000
contratos e 20.000 pedidos, e grava `resultados/resultados.json`:

| Execução | Resultado |
| --- | --- |
| Normal | os três assets produzidos e as três checagens passando; 225.519 linhas lidas, 2.150 rejeitadas (0,95%), LightGBM com AUC 0,931, 92 nós do dbt sem aviso |
| Limite de rejeição zerado | a checagem de rejeição reprova, **o modelo não roda** e a checagem dele nem é avaliada; o warehouse, que é ramo independente, segue e fica pronto |

A segunda linha é a prova de que "bloqueante" funciona: sem ela, seria só uma
palavra no código. O Dagster imprime o erro da checagem reprovada nessa
execução; é o esperado.

## Observabilidade

Cada asset grava metadados no Dagster (linhas lidas, rejeitadas, taxa de
rejeição, AUC, nós do dbt, hash do modelo) e, pelo módulo comum, as métricas de
execução em `.prom` com o id no log (ver [observabilidade](https://github.com/CamilaRaimundo/Portfolio-Ciencia-de-Dados/blob/main/observabilidade/README.md)).

## Como rodar

```bash
uv sync --all-groups

# instância local com telemetria desligada
export DAGSTER_HOME="$PWD"
export PORTFOLIO_DADOS_DIR="$PWD/dados_orquestrados"

uv run dagster dev -m orquestracao.definicoes --host 127.0.0.1
# painel em http://127.0.0.1:3000; materializar tudo ou um asset

# ou, sem painel: as duas execuções medidas
uv run python -m orquestracao medir
```

## Como testar

```bash
uv run pytest
```

Onze testes. Eles materializam os três assets de verdade, numa pasta temporária
e com volume pequeno, e conferem: sucesso da execução, um evento por asset, as
três checagens passando, o modelo treinado sobre a gold do MIS de Recuperação de Crédito, a checagem de
rejeição reprovando 30%, as definições carregando com agenda e frescor, e a
execução com limite zerado bloqueando o modelo sem parar o warehouse.

## Segurança

- Telemetria do Dagster desligada em `dagster.yaml`.
- O painel não tem autenticação: sobe só em `127.0.0.1`. Em produção, ficaria
  atrás de proxy com SSO.
- Pastas vêm de variável de ambiente; nenhum caminho absoluto no código.
- Nenhum segredo: os assets não acessam serviço externo.

## Limites

- Roda num processo só (executor padrão). Em produção, executor em fila ou
  Kubernetes, e banco Postgres para a instância.
- A agenda depende do `dagster-daemon` ligado.
