"""Ponto de entrada do Dagster: `dagster dev -m orquestracao.definicoes`.

Agenda diária às 6h de Brasília, antes de a operação montar a fila do dia.
O frescor fica no próprio asset (`FRESCOR`, em assets.py): às 8h a carteira e
o warehouse precisam ter sido atualizados desde as 6h.
"""

from __future__ import annotations

import os

from dagster import (
    AssetSelection,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
)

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

FUSO = "America/Sao_Paulo"
ASSETS = [carteira_cobranca, modelo_propensao, warehouse_ecommerce]
CHECKS = [rejeicao_dentro_do_limite, modelo_supera_a_regra, dbt_sem_aviso]

atualizacao_diaria = define_asset_job("atualizacao_diaria", selection=AssetSelection.all())

agenda_diaria = ScheduleDefinition(
    name="todo_dia_as_6h",
    job=atualizacao_diaria,
    cron_schedule="0 6 * * *",
    execution_timezone=FUSO,
)

defs = Definitions(
    assets=ASSETS,
    asset_checks=CHECKS,
    jobs=[atualizacao_diaria],
    schedules=[agenda_diaria],
    resources={
        "pastas": Pastas(raiz=os.environ.get("PORTFOLIO_DADOS_DIR", "dados_orquestrados")),
        "limites": Limites(),
    },
)
