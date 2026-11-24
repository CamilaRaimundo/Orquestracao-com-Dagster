"""Ponto de entrada do Dagster: `dagster dev -m orquestracao.definicoes`.

Agenda diária às 6h de Brasília, antes de a operação montar a fila do dia, e
checagem de frescor: se a carteira ou o warehouse passarem de 26 horas sem
atualizar, o painel do Dagster mostra a falha (é o "não rodou" do lado do
orquestrador, que complementa o alerta do Prometheus).
"""

from __future__ import annotations

import os
from datetime import timedelta

from dagster import (
    AssetSelection,
    Definitions,
    ScheduleDefinition,
    build_last_update_freshness_checks,
    build_sensor_for_freshness_checks,
    define_asset_job,
)

from orquestracao.assets import (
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

frescor = build_last_update_freshness_checks(
    assets=[carteira_cobranca, warehouse_ecommerce],
    lower_bound_delta=timedelta(hours=26),
    timezone=FUSO,
)
sensor_de_frescor = build_sensor_for_freshness_checks(freshness_checks=frescor)

defs = Definitions(
    assets=ASSETS,
    asset_checks=[*CHECKS, *frescor],
    jobs=[atualizacao_diaria],
    schedules=[agenda_diaria],
    sensors=[sensor_de_frescor],
    resources={"pastas": Pastas(raiz=os.environ.get("PORTFOLIO_DADOS_DIR", "dados_orquestrados"))},
)
