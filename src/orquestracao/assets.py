"""Assets do portfólio: o que é produzido, a partir de quê, e como se sabe
que ficou bom.

    carteira_cobranca (MIS de Recuperação de Crédito)  ->  modelo_propensao (Propensão a Pagamento)
    warehouse_ecommerce (Analytics Engineering)

Cada asset grava o seu produto numa pasta (o recurso `Pastas`) e um
`resumo.json` com as contagens. As checagens leem o resumo: separar quem
produz de quem confere é o que deixa uma checagem falhar sem derrubar o
produto, e mostra no painel do Dagster o motivo da falha.

As três etapas são idempotentes: rodar de novo sobre a mesma pasta reescreve o
resultado inteiro, sem duplicar linha. É isso que torna seguro o retry
automático da política abaixo.
"""

# Sem `from __future__ import annotations` de propósito: o Dagster lê as
# anotações em tempo de execução para descobrir a classe de configuração e o
# recurso de cada asset. Com anotação adiada, elas viram texto e a definição
# falha ("ConfigCarteira cannot be resolved").

import json
from datetime import timedelta
from pathlib import Path
from typing import Any

import pandas as pd
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    Backoff,
    Config,
    ConfigurableResource,
    FreshnessPolicy,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
    asset_check,
)

from mis_credito.application.pipeline import executar
from mis_credito.domain.carteira import ParametrosDaCarteira
from mis_credito.infrastructure.gerador import gerar
from propensao.application.experimento import (
    Configuracao,
    base_da_gold,
    treinar_sobre_base,
)
from shared.execucao import execucao
from shared.semente import Semente
from warehouse_dbt.carga import gravar_raw, tabelas_em_escala
from warehouse_dbt.executor import rodar as rodar_dbt

# Falha transitória (disco, banco local ocupado) se resolve repetindo; erro de
# regra não. Duas tentativas com espera crescente, e depois falha de vez.
RETRY = RetryPolicy(max_retries=2, delay=10, backoff=Backoff.EXPONENTIAL)
LIMITE_DE_REJEICAO = 0.05
# Às 8h de Brasília a fila do dia é montada; o dado precisa ter sido
# atualizado depois das 6h, quando a agenda dispara. Duas horas cobrem a
# execução e as tentativas do retry. Se não, o painel marca o asset como
# atrasado (o "não rodou" do lado do orquestrador; o Prometheus tem o dele).
FRESCOR = FreshnessPolicy.cron(
    deadline_cron="0 8 * * *", lower_bound_delta=timedelta(hours=2), timezone="America/Sao_Paulo"
)
TABELAS_DA_GOLD_P5 = ("fato_acionamento", "fato_acordo", "fato_pagamento", "dim_contrato")


class Pastas(ConfigurableResource["Pastas"]):
    """Onde cada asset grava. Vem de configuração, nunca escrito no código."""

    raiz: str

    def de(self, nome: str) -> Path:
        pasta = Path(self.raiz) / nome
        pasta.mkdir(parents=True, exist_ok=True)
        return pasta


class Limites(ConfigurableResource["Limites"]):
    """Limites de qualidade das checagens. Vêm de configuração para a operação
    poder apertar ou afrouxar sem mudar código, e para o teste provar que a
    checagem bloqueante segura o resto do grafo."""

    rejeicao_maxima: float = LIMITE_DE_REJEICAO


class ConfigCarteira(Config):
    contratos: int = 8_000
    meses: int = 12
    semente: int = 20261016


class ConfigWarehouse(Config):
    pedidos: int = 20_000
    semente: int = 20261016


class ConfigModelo(Config):
    semente: int = 20261016


def _gravar_resumo(pasta: Path, dados: dict[str, Any]) -> None:
    (pasta / "resumo.json").write_text(
        json.dumps(dados, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )


def ler_resumo(pasta: Path) -> dict[str, Any]:
    dados: dict[str, Any] = json.loads((pasta / "resumo.json").read_text(encoding="utf-8"))
    return dados


@asset(
    group_name="cobranca",
    retry_policy=RETRY,
    kinds={"python", "parquet"},
    freshness_policy=FRESCOR,
)
def carteira_cobranca(
    context: AssetExecutionContext, config: ConfigCarteira, pastas: Pastas
) -> MaterializeResult[None]:
    """MIS de Recuperação de Crédito: base de cobrança em bronze, silver e gold, com rejeição por motivo."""
    pasta = pastas.de("credito")
    with execucao("orquestracao", "carteira_cobranca"):
        base = gerar(
            ParametrosDaCarteira(contratos=config.contratos, meses=config.meses),
            Semente(config.semente),
            com_falhas=True,
        )
        resultado = executar(base, pasta, gravar=True)
    lidas = sum(len(df) for df in resultado.bronze.values())
    rejeitadas = resultado.total_rejeitado
    resumo = {
        "linhas_lidas": lidas,
        "linhas_rejeitadas": rejeitadas,
        "motivos": resultado.motivos_de_rejeicao(),
    }
    _gravar_resumo(pasta, resumo)
    context.log.info(f"{lidas} linhas lidas, {rejeitadas} rejeitadas")
    return MaterializeResult(
        metadata={
            "linhas_lidas": lidas,
            "linhas_rejeitadas": rejeitadas,
            "taxa_de_rejeicao": MetadataValue.float(rejeitadas / lidas if lidas else 0.0),
            "pasta": MetadataValue.path(str(pasta / "gold")),
        }
    )


@asset_check(asset=carteira_cobranca, blocking=True)
def rejeicao_dentro_do_limite(pastas: Pastas, limites: Limites) -> AssetCheckResult:
    """Mais de 5% de rejeição quase sempre é origem que mudou. Bloqueia o modelo."""
    resumo = ler_resumo(pastas.de("credito"))
    taxa = resumo["linhas_rejeitadas"] / max(resumo["linhas_lidas"], 1)
    return AssetCheckResult(
        passed=taxa <= limites.rejeicao_maxima,
        severity=AssetCheckSeverity.ERROR,
        metadata={"taxa_de_rejeicao": taxa, "limite": limites.rejeicao_maxima},
        description="rejeição na silver contra o limite configurado",
    )


@asset(
    group_name="cobranca", deps=[carteira_cobranca], retry_policy=RETRY, kinds={"python", "mlflow"}
)
def modelo_propensao(
    context: AssetExecutionContext, config: ConfigModelo, pastas: Pastas
) -> MaterializeResult[None]:
    """Propensão a Pagamento: modelo treinado sobre a gold que o MIS de Recuperação de Crédito acabou de gravar."""
    gold_pasta = pastas.de("credito") / "gold"
    gold = {nome: pd.read_parquet(gold_pasta / f"{nome}.parquet") for nome in TABELAS_DA_GOLD_P5}
    pasta = pastas.de("propensao")
    configuracao = Configuracao(semente=config.semente)
    with execucao("orquestracao", "modelo_propensao") as medicao:
        base = base_da_gold(gold, configuracao)
        medicao.contar("linhas_modelagem", len(base))
        resultado, cartao = treinar_sobre_base(
            base, configuracao, pasta / "modelo", pasta / "mlruns"
        )
    escolhido = resultado.teste[resultado.escolha.nome]
    _, ic_baixo, _ = resultado.diferenca_para_regra
    _gravar_resumo(
        pasta,
        {
            "modelo": resultado.escolha.nome,
            "auc_teste": escolhido.auc,
            "ic_baixo_da_diferenca_para_regra": ic_baixo,
            "sha256": cartao.sha256,
        },
    )
    context.log.info(f"escolhido {resultado.escolha.nome}, AUC {escolhido.auc:.3f}")
    return MaterializeResult(
        metadata={
            "modelo": resultado.escolha.nome,
            "auc_teste": escolhido.auc,
            "ganho_sobre_a_regra_ic_baixo": ic_baixo,
            "sha256": cartao.sha256,
        }
    )


@asset_check(asset=modelo_propensao, blocking=True)
def modelo_supera_a_regra(pastas: Pastas) -> AssetCheckResult:
    """Modelo que não supera a regra da operação não vale a manutenção."""
    resumo = ler_resumo(pastas.de("propensao"))
    return AssetCheckResult(
        passed=resumo["ic_baixo_da_diferenca_para_regra"] > 0,
        severity=AssetCheckSeverity.ERROR,
        metadata={"ic_baixo": resumo["ic_baixo_da_diferenca_para_regra"]},
        description="limite inferior do IC 95% da diferença de AUC acima de zero",
    )


@asset(
    group_name="ecommerce",
    retry_policy=RETRY,
    kinds={"dbt", "duckdb"},
    freshness_policy=FRESCOR,
)
def warehouse_ecommerce(
    context: AssetExecutionContext, config: ConfigWarehouse, pastas: Pastas
) -> MaterializeResult[None]:
    """Analytics Engineering: warehouse dbt construído e testado sobre a base em escala."""
    pasta = pastas.de("warehouse")
    banco = pasta / "warehouse.duckdb"
    with execucao("orquestracao", "warehouse_ecommerce") as medicao:
        gravar_raw(banco, tabelas_em_escala(config.pedidos, config.semente))
        resultado = rodar_dbt(["build", "--full-refresh"], banco)
        medicao.contar("nos_dbt", len(resultado.nos))
    _gravar_resumo(
        pasta,
        {"nos": len(resultado.nos), "falhas": resultado.falhas(), "avisos": resultado.avisos()},
    )
    context.log.info(f"{len(resultado.nos)} nós do dbt")
    return MaterializeResult(
        metadata={
            "nos_dbt": len(resultado.nos),
            "avisos": len(resultado.avisos()),
            "banco": MetadataValue.path(str(banco)),
        }
    )


@asset_check(asset=warehouse_ecommerce)
def dbt_sem_aviso(pastas: Pastas) -> AssetCheckResult:
    """Aviso do dbt não bloqueia, mas aparece: pagamento menor que o pedido."""
    resumo = ler_resumo(pastas.de("warehouse"))
    return AssetCheckResult(
        passed=not resumo["avisos"],
        severity=AssetCheckSeverity.WARN,
        metadata={"avisos": len(resumo["avisos"])},
    )
