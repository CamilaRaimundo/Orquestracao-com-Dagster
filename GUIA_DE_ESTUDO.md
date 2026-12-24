# Guia de estudo da Orquestração com Dagster

Orquestração é a parte que costuma separar quem fez curso de quem já colocou
pipeline em produção. Este guia explica o que é cada peça e como falar dela.

## O que é orquestrar

Um pipeline tem etapas que dependem umas das outras: primeiro limpar o dado,
depois montar a gold, depois treinar o modelo. O orquestrador:

1. roda cada etapa na ordem certa;
2. tenta de novo quando a falha é passageira;
3. para tudo que depende de uma etapa que deu errado;
4. agenda a execução (todo dia às 6h);
5. mostra o histórico e avisa quando o dado ficou velho.

## Asset, a ideia central do Dagster

No Airflow clássico você pensa em **tarefas** ("rode este script"). No Dagster
você pensa em **assets**, o que é produzido ("a carteira de cobrança", "o
modelo"). A dependência é entre produtos: o modelo depende da carteira. O dbt
pensa igual (cada modelo é uma tabela), e o Airflow 3 também passou a ter
Assets.

## As peças do projeto, uma por uma

| Peça | O que faz | No Airflow seria |
| --- | --- | --- |
| `@asset` | declara um produto e de quem ele depende (`deps`) | uma `@task` ou um Asset |
| `MaterializeResult` com metadados | registra contagens e métricas de cada execução | XCom ou log |
| `@asset_check(blocking=True)` | confere o produto e, se falhar, impede o que vem depois | uma tarefa de validação antes da próxima |
| `RetryPolicy` | repete a etapa em falha passageira, com espera crescente | `retries` e `retry_exponential_backoff` |
| `ScheduleDefinition` | roda todo dia às 6h de Brasília | `schedule="0 6 * * *"` |
| política de frescor | às 8h, avisa se o asset não atualizou desde as 6h | SLA ou sensor de frescor |
| `ConfigurableResource` (`Pastas`) | dá a cada asset a pasta onde gravar, vinda de configuração | Connection ou Variable |

## Idempotência (pergunta certa de entrevista)

"Se o pipeline rodar duas vezes, o que acontece?" Aqui, nada de errado: cada
etapa reescreve o resultado inteiro. Sem isso, o retry duplicaria linhas. Em
pipeline incremental, a idempotência vem de processar por partição (um dia, um
mês) e substituir a partição inteira.

## Perguntas de entrevista, com a resposta

**"Já orquestrou pipelines?"** Sim: assets dependentes, checagem bloqueante de
qualidade, retry com backoff, frescor e agenda, testado com materialização de
verdade no pytest.

**"O que faz quando a qualidade do dado cai?"** A checagem de rejeição acima de
5% bloqueia o treino do modelo. Melhor não atualizar o modelo do que atualizar
com dado ruim.

**"Por que Dagster e não Airflow?"** Explique o ADR: Airflow é o mais pedido,
mas não roda nativo no Windows; o conceito é o mesmo, e a tabela acima mostra a
equivalência de cada peça.

## Exercícios

1. Mude o limite de rejeição para 1% e rode os testes: qual falha?
2. Acrescente um asset `painel_receita` que depende do `warehouse_ecommerce` e
   grava a receita mensal em CSV.
3. Rode `dagster dev` e materialize só o `modelo_propensao`: o que o Dagster faz
   se a carteira ainda não existe?
