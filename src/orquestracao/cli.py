"""Linha de comando da Orquestração com Dagster.

    python -m orquestracao medir   roda o grafo inteiro duas vezes (normal e com a checagem
               reprovando) e grava resultados/resultados.json

Para o painel, a agenda e o sensor de frescor: `dagster dev -m orquestracao.definicoes`.
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

from orquestracao.medicao import Volume, medir
from shared.registro import configurar
from shared.resultados import gravar_resultados

app = typer.Typer(
    help="Orquestração com Dagster. Dados simulados.",
    no_args_is_help=True,
    add_completion=False,
)
console = Console()


@app.callback()
def principal(verboso: Annotated[bool, typer.Option("--verboso", "-v")] = False) -> None:
    configurar("DEBUG" if verboso else "WARNING")


@app.command("medir")
def medir_grafo(
    contratos: Annotated[int, typer.Option(min=500, max=50_000)] = 8_000,
    pedidos: Annotated[int, typer.Option(min=100, max=200_000)] = 20_000,
    resultados: Annotated[Path, typer.Option()] = Path("resultados/resultados.json"),
) -> None:
    """Execução normal e execução com limite zerado, em pasta temporária."""
    # O MLflow deixa o SQLite aberto até o fim do processo; no Windows isso
    # impede apagar a pasta, e o resultado já está calculado nessa hora.
    with tempfile.TemporaryDirectory(prefix="orquestracao-", ignore_cleanup_errors=True) as pasta:
        dados = medir(Path(pasta), Volume(contratos=contratos, pedidos=pedidos))

    normal = dados["execucao_normal"]
    bloqueio = dados["execucao_com_limite_zerado"]
    tabela = Table(title="Checagens (dados simulados)")
    tabela.add_column("checagem")
    tabela.add_column("normal")
    tabela.add_column("limite zerado")
    for nome, passou in normal["checagens"].items():
        no_bloqueio = bloqueio["checagens"].get(nome)
        tabela.add_row(
            nome,
            "passou" if passou else "reprovou",
            "não rodou" if no_bloqueio is None else ("passou" if no_bloqueio else "reprovou"),
        )
    console.print(tabela)
    console.print(f"execução normal: {'sucesso' if normal['sucesso'] else 'falha'}")
    console.print(f"modelo bloqueado com limite zerado: {bloqueio['modelo_bloqueado']}")
    gravar_resultados(dados, resultados)

    if not normal["sucesso"] or not bloqueio["modelo_bloqueado"]:
        raise typer.Exit(code=1)
