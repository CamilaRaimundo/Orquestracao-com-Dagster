"""Materializa os assets de verdade, em pasta temporária e com volume pequeno."""

from __future__ import annotations

import json

import pytest
from dagster import AssetKey, materialize

from orquestracao.assets import (
    Limites,
    Pastas,
    carteira_cobranca,
    dbt_sem_aviso,
    ler_resumo,
    modelo_propensao,
    modelo_supera_a_regra,
    rejeicao_dentro_do_limite,
    warehouse_ecommerce,
)
from orquestracao.definicoes import agenda_diaria, defs

CONFIG_PEQUENA = {
    "ops": {
        "carteira_cobranca": {"config": {"contratos": 1_500, "meses": 12}},
        "warehouse_ecommerce": {"config": {"pedidos": 300}},
    }
}


@pytest.fixture(scope="module")
def execucao(tmp_path_factory):
    pasta = tmp_path_factory.mktemp("orquestrado")
    resultado = materialize(
        [
            carteira_cobranca,
            modelo_propensao,
            warehouse_ecommerce,
            rejeicao_dentro_do_limite,
            modelo_supera_a_regra,
            dbt_sem_aviso,
        ],
        resources={"pastas": Pastas(raiz=str(pasta)), "limites": Limites()},
        run_config=CONFIG_PEQUENA,
    )
    return resultado, pasta


def test_a_execucao_termina_com_sucesso(execucao):
    resultado, _ = execucao
    assert resultado.success


def test_eventos_de_materializacao_por_asset(execucao):
    resultado, _ = execucao
    chaves = {
        evento.event_specific_data.materialization.asset_key
        for evento in resultado.get_asset_materialization_events()
    }
    assert chaves == {
        AssetKey("carteira_cobranca"),
        AssetKey("modelo_propensao"),
        AssetKey("warehouse_ecommerce"),
    }


def test_checagens_passam_na_base_padrao(execucao):
    resultado, _ = execucao
    avaliacoes = {a.check_name: a.passed for a in resultado.get_asset_check_evaluations()}
    assert avaliacoes == {
        "rejeicao_dentro_do_limite": True,
        "modelo_supera_a_regra": True,
        "dbt_sem_aviso": True,
    }


def test_modelo_treinou_sobre_a_gold_do_credito(execucao):
    _, pasta = execucao
    assert (pasta / "credito" / "gold" / "fato_acionamento.parquet").exists()
    resumo = ler_resumo(pasta / "propensao")
    assert resumo["modelo"]
    assert len(resumo["sha256"]) == 64


def test_rejeicao_acima_do_limite_reprova(tmp_path):
    (tmp_path / "credito").mkdir()
    (tmp_path / "credito" / "resumo.json").write_text(
        json.dumps({"linhas_lidas": 100, "linhas_rejeitadas": 30, "motivos": {}}),
        encoding="utf-8",
    )
    resultado = rejeicao_dentro_do_limite(Pastas(raiz=str(tmp_path)), Limites())
    assert not resultado.passed
    assert resultado.metadata["limite"].value == 0.05


def test_definicoes_carregam_com_agenda_e_frescor():
    repositorio = defs.get_repository_def()
    assert repositorio.has_schedule_def("todo_dia_as_6h")
    assert agenda_diaria.cron_schedule == "0 6 * * *"
    assert agenda_diaria.execution_timezone == "America/Sao_Paulo"
    checagens = {chave.name for chave in repositorio.asset_graph.asset_check_keys}
    assert {"rejeicao_dentro_do_limite", "modelo_supera_a_regra", "dbt_sem_aviso"} <= checagens
    grafo = repositorio.asset_graph
    for nome in ("carteira_cobranca", "warehouse_ecommerce"):
        politica = grafo.get(AssetKey(nome)).freshness_policy
        assert politica is not None
        assert politica.deadline_cron == "0 8 * * *"
        assert politica.timezone == "America/Sao_Paulo"
