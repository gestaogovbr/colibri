"""Prepara o HTML autocontido do Quarto para publicar como artefato no claude.ai.

Com embed-resources: true, o Quarto embute o CSS e o JS como <link href="data:text/css,...">
e <script src="data:application/javascript,...">. A política de segurança (CSP) do
visualizador de artefatos bloqueia CSS e scripts vindos de data:, e a página aparece sem
estilo nenhum. Este script troca cada um por <style> e <script> inline (fontes em data:
dentro do CSS são permitidas e ficam como estão) e põe a <meta name="claude:search"> logo
depois do <title>.

Uso:

    python posprocessar_artifact.py pagina.html index.html \
        --busca "Documentação do pipeline X do Colibri, para desenvolvedores e analistas. ..."
"""

import argparse
import base64
import re
import sys
import urllib.parse
from html import escape


def decodificar(uri: str) -> str:
    cabecalho, _, corpo = uri.partition(",")
    if ";base64" in cabecalho:
        return base64.b64decode(corpo).decode("utf-8")
    return urllib.parse.unquote(corpo)


def css_inline(m: re.Match) -> str:
    attrs = re.sub(r'\s*(rel|append-hash)="[^"]*"', "", m.group(2))
    return "<style" + attrs + ">" + decodificar(m.group(1)).replace("</style", "<\\/style") + "</style>"


def js_inline(m: re.Match) -> str:
    attrs = (m.group(1) or "") + (m.group(3) or "")
    return "<script" + attrs + ">" + decodificar(m.group(2)).replace("</script", "<\\/script") + "</script>"


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("entrada", help="HTML gerado pelo quarto render com embed-resources")
    p.add_argument("saida", help="HTML a publicar (index.html)")
    p.add_argument(
        "--busca",
        required=True,
        help="2 a 4 frases sobre a página, para a meta claude:search",
    )
    a = p.parse_args()

    with open(a.entrada, encoding="utf-8") as f:
        s = f.read()
    s = re.sub(r'<link href="(data:text/css[^"]*)"([^>]*)>', css_inline, s)
    s = re.sub(
        r'<script((?:\s+(?!src=)[a-z-]+="[^"]*")*)\s+src="(data:application/javascript[^"]*)"'
        r'((?:\s+[a-z-]+="[^"]*")*)\s*></script>',
        js_inline,
        s,
    )
    s = re.sub(r'\s*<meta name="claude:search"[^>]*>', "", s)
    m = re.search(r"<title>.*?</title>", s, re.DOTALL)
    if not m:
        print("HTML sem <title>.", file=sys.stderr)
        return 1
    meta = f'<meta name="claude:search" content="{escape(a.busca)}">'
    s = s[: m.end()] + "\n" + meta + s[m.end() :]
    with open(a.saida, "w", encoding="utf-8") as f:
        f.write(s)

    restantes = len(re.findall(r'<(?:link|script)[^>]*(?:href|src)="data:', s))
    print(f"{a.saida}: {restantes} link/script ainda em data: (deve ser 0)")
    return 1 if restantes else 0


if __name__ == "__main__":
    sys.exit(main())
