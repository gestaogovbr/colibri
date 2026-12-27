"""Demonstra o fluxo CATMAT local com três fotografias sintéticas."""

import argparse
import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

from ingestion.catmats.aplicacao import aplicar_lote_local
from ingestion.catmats.captura import ResultadoCaptura
from ingestion.catmats.manifesto import Manifesto
from ingestion.catmats.orquestracao import preparar_execucao
from ingestion.catmats.snapshot import CABECALHO_ESPERADO

_FONTE = "catmat-demonstracao"
_AMBIENTE = "local"
_FOTOGRAFIAS = (
    ((1, "Um", True), (2, "Dois", True)),
    ((1, "Um alterado", False), (3, "Três", True)),
    ((1, "Um alterado", False), (2, "Dois", True), (3, "Três", True)),
)


def demonstrar(raiz: Path) -> None:
    """Prepara e aplica os lotes de demonstração em um diretório novo."""
    raiz = raiz.resolve()
    raiz.mkdir(parents=True)
    dados, catalogo, manifesto = raiz / "lake", raiz / "catmat.ducklake", raiz / "manifesto.duckdb"
    dados.mkdir()
    capturas = iter(enumerate(_FOTOGRAFIAS))

    def captura_sintetica(destino: Path, *, referencia=None) -> ResultadoCaptura:
        indice, materiais = next(capturas)
        linhas = [";".join(CABECALHO_ESPERADO)]
        for item, descricao, ativo in materiais:
            linhas.append(f"1;Grupo;10;Classe;101;PDM;{item};{descricao};0012;;2026-12-15 10:00:00;{ativo}")
        corpo = ("\n".join(linhas) + "\n").encode()
        destino.write_bytes(corpo)
        observado = datetime(2026, 12, 16, tzinfo=UTC) + timedelta(days=indice)
        return ResultadoCaptura("recebido", destino, sha256(corpo).hexdigest(), len(corpo), None, None, observado)

    with patch("ingestion.catmats.orquestracao.baixar_snapshot", side_effect=captura_sintetica):
        for nome in ("a", "b", "c"):
            preparado = preparar_execucao(
                raiz / "artefatos",
                manifesto,
                fonte=_FONTE,
                ambiente=_AMBIENTE,
                execucao=nome,
                versao_conversao="1",
                versao_comparador="1",
            )
            if preparado.lote is None:
                raise RuntimeError("O exemplo esperava um lote para cada fotografia")
            lote = preparado.lote
            with Manifesto(manifesto) as banco:
                banco.liberar_completude(
                    lote.id, responsavel="exemplo local", justificativa="fotografia sintética controlada"
                )
            referencia = aplicar_lote_local(
                manifesto, catalogo, dados, lote_id=lote.id, fonte=_FONTE, ambiente=_AMBIENTE
            )
            print(json.dumps({"fotografia_sintetica": nome, "geracao": referencia.geracao, "eventos": lote.contagens}))

    perfil = {
        "colibri": {
            "target": "local",
            "outputs": {
                "local": {
                    "type": "duckdb",
                    "path": str(raiz / "sessao-dbt.duckdb"),
                    "schema": "main",
                    "threads": 1,
                    "settings": {"autoinstall_known_extensions": False, "autoload_known_extensions": True},
                    "attach": [
                        {"path": f"ducklake:{catalogo}", "alias": "lake", "options": {"data_path": str(dados)}}
                    ],
                }
            },
        }
    }
    (raiz / "profiles.yml").write_text(json.dumps(perfil, indent=2) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("diretorio", type=Path, help="Diretório novo da demonstração")
    demonstrar(parser.parse_args().diretorio)


if __name__ == "__main__":
    main()
