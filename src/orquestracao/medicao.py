"""Mede o grafo de verdade: uma execução normal e uma com a checagem reprovando.

A segunda execução é a prova de que a checagem bloqueante funciona: com o
limite de rejeição zerado, a carteira é produzida, a checagem reprova e o
modelo não roda. Sem isso, "checagem bloqueante" seria só uma palavra no
código.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dagster import AssetKey, ExecuteInProcessResult, materialize

from orquestracao.assets import (
    Limites,
    Pastas,
    carteira_cobranca,
    dbt_sem_aviso,
    modelo_propensao,
    modelo_supera_a_regra,
    rejeicao_dentro_do_limite,
    warehouse_ecommerce,
)

GRAFO = [
    carteira_cobranca,
    modelo_propensao,
    warehouse_ecommerce,
    rejeicao_dentro_do_limite,
    modelo_supera_a_regra,
    dbt_sem_aviso,
]


@dataclass(frozen=True)
class Volume:
    contratos: int = 8_000
    pedidos: int = 20_000

    def config(self) -> dict[str, Any]:
        return {
            "ops": {
                "carteira_cobranca": {"config": {"contratos": self.contratos}},
                "warehouse_ecommerce": {"config": {"pedidos": self.pedidos}},
            }
        }


def _rodar(pasta: Path, volume: Volume, limites: Limites) -> ExecuteInProcessResult:
    return materialize(
        GRAFO,
        resources={"pastas": Pastas(raiz=str(pasta)), "limites": limites},
        run_config=volume.config(),
        raise_on_error=False,
    )


def _materializados(resultado: ExecuteInProcessResult) -> dict[str, dict[str, Any]]:
    saida: dict[str, dict[str, Any]] = {}
    for evento in resultado.get_asset_materialization_events():
        materializacao = evento.event_specific_data.materialization  # type: ignore[union-attr]
        metadados = {
            chave: valor.value
            for chave, valor in materializacao.metadata.items()
            if isinstance(valor.value, int | float | str) and chave not in {"pasta", "banco"}
        }
        saida[materializacao.asset_key.to_user_string()] = metadados
    return saida


def _checagens(resultado: ExecuteInProcessResult) -> dict[str, bool]:
    return {a.check_name: a.passed for a in resultado.get_asset_check_evaluations()}


def medir(pasta: Path, volume: Volume | None = None) -> dict[str, Any]:
    volume = volume or Volume()
    inicio = time.perf_counter()
    normal = _rodar(pasta / "normal", volume, Limites())
    duracao = time.perf_counter() - inicio

    bloqueio = _rodar(pasta / "bloqueio", volume, Limites(rejeicao_maxima=0.0))
    materializados_no_bloqueio = _materializados(bloqueio)

    return {
        "projeto": "Orquestracao-com-Dagster",
        "dados": "simulados (bases do MIS de Recuperação de Crédito e do SQL Analítico)",
        "volume": {"contratos": volume.contratos, "pedidos": volume.pedidos},
        "execucao_normal": {
            "sucesso": normal.success,
            "assets": _materializados(normal),
            "checagens": _checagens(normal),
            "segundos": round(duracao, 1),
        },
        "execucao_com_limite_zerado": {
            "sucesso": bloqueio.success,
            "checagens": _checagens(bloqueio),
            "assets_produzidos": sorted(materializados_no_bloqueio),
            "modelo_bloqueado": AssetKey("modelo_propensao").to_user_string()
            not in materializados_no_bloqueio,
        },
    }
