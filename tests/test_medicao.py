"""A checagem bloqueante segura o grafo: medido numa execução de verdade."""

from __future__ import annotations

import json

import pytest
from typer.testing import CliRunner

from orquestracao.cli import app
from orquestracao.medicao import Volume, medir

PEQUENO = Volume(contratos=1_500, pedidos=300)


@pytest.fixture(scope="module")
def medicao(tmp_path_factory):
    return medir(tmp_path_factory.mktemp("medicao"), PEQUENO)


def test_execucao_normal_produz_os_tres_assets(medicao):
    normal = medicao["execucao_normal"]
    assert normal["sucesso"]
    assert set(normal["assets"]) == {"carteira_cobranca", "modelo_propensao", "warehouse_ecommerce"}
    assert all(normal["checagens"].values())


def test_limite_zerado_reprova_a_checagem_e_bloqueia_o_modelo(medicao):
    bloqueio = medicao["execucao_com_limite_zerado"]
    assert not bloqueio["sucesso"]
    assert bloqueio["checagens"]["rejeicao_dentro_do_limite"] is False
    assert bloqueio["modelo_bloqueado"]
    assert "modelo_propensao" not in bloqueio["assets_produzidos"]
    assert "modelo_supera_a_regra" not in bloqueio["checagens"]


def test_ramo_independente_segue_quando_outro_e_bloqueado(medicao):
    bloqueio = medicao["execucao_com_limite_zerado"]
    assert "warehouse_ecommerce" in bloqueio["assets_produzidos"]


def test_metadados_publicados_sao_numeros_e_nao_caminhos(medicao):
    carteira = medicao["execucao_normal"]["assets"]["carteira_cobranca"]
    assert carteira["linhas_lidas"] > carteira["linhas_rejeitadas"] > 0
    assert "pasta" not in carteira


def test_linha_de_comando_grava_resultados(tmp_path):
    destino = tmp_path / "resultados.json"
    saida = CliRunner().invoke(
        app, ["medir", "--contratos", "1500", "--pedidos", "300", "--resultados", str(destino)]
    )
    assert saida.exit_code == 0, saida.output
    dados = json.loads(destino.read_text(encoding="utf-8"))
    assert dados["execucao_com_limite_zerado"]["modelo_bloqueado"] is True
