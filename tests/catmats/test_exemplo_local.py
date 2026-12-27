import json
import subprocess
import sys


def test_exemplo_reutiliza_manifesto_entre_processos_e_isola_diretorios(tmp_path):
    def executar(raiz, fotografia):
        resultado = subprocess.run(
            [sys.executable, "-m", "ingestion.catmats.exemplo_local", str(raiz), "--fotografia", fotografia],
            check=True,
            capture_output=True,
            text=True,
        )
        return json.loads(resultado.stdout)

    raiz = tmp_path / "retomada"
    primeira = executar(raiz, "a")
    segunda = executar(raiz, "b")
    isolada = executar(tmp_path / "isolada", "b")

    assert (primeira["geracao_base"], primeira["geracao"], primeira["fotografia_base_id"]) == (0, 1, None)
    assert primeira["eventos"] == {"INSERT": 2, "UPDATE": 0, "DELETE": 0}
    assert (segunda["geracao_base"], segunda["geracao"]) == (1, 2)
    assert segunda["fotografia_base_id"] == primeira["fotografia_id"]
    assert segunda["eventos"] == {"INSERT": 1, "UPDATE": 1, "DELETE": 1}
    assert (isolada["geracao_base"], isolada["geracao"], isolada["fotografia_base_id"]) == (0, 1, None)
    assert isolada["fotografia_id"] != segunda["fotografia_id"]
    assert isolada["eventos"] == {"INSERT": 2, "UPDATE": 0, "DELETE": 0}

    for diretorio in (raiz, tmp_path / "isolada"):
        assert (diretorio / "manifesto.duckdb").is_file()
        assert (diretorio / "catmat.ducklake").is_file()
        assert (diretorio / "lake").is_dir()
        assert (diretorio / "artefatos" / "deltas").is_dir()
