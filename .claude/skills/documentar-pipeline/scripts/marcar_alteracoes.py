"""Marca, numa página renderizada pelo Quarto, o que mudou em relação à página publicada.

Põe na página uma caixa de seleção "Marcar alterações em relação à página publicada".
Marcada, ela destaca os blocos (títulos, parágrafos, itens de lista, linhas de tabela,
blocos de código) novos, alterados e removidos, e mostra botões para ir de uma alteração
à seguinte. É para a revisão de um PR de documentação: na prévia como artefato ou num HTML
do _book aberto no navegador. Não publique no livro uma página marcada.

A comparação roda no navegador: o script embute o conteúdo da página publicada num
<template> (inerte: nada nele carrega nem roda) e o JavaScript compara os blocos dos dois
lados pelo texto, ignorando a numeração das seções e dos capítulos.

Uso, de dentro do repositório:

    # capítulo do livro, contra a versão publicada na gh-pages
    python marcar_alteracoes.py docs/_book/pipelines/ncm.html /tmp/ncm-marcado.html \\
        --publicada origin/gh-pages:pipelines/ncm.html

--publicada aceita <ref>:<caminho> do git, uma URL (https://gestaogovbr.github.io/colibri/
documentacao/...) ou um arquivo. Se a página ainda não foi publicada (o caminho não existe
no ref), todos os blocos aparecem como novos.

Rode antes do posprocessar_artifact.py quando a saída for virar artefato.
"""

import argparse
import json
import re
import subprocess
import sys
import urllib.error
import urllib.request

ABRE_MAIN = re.compile(r'<main\b[^>]*id="quarto-document-content"[^>]*>')

CSS = """
<style id="marcar-alteracoes-css">
.alteracoes-controle{position:fixed;right:16px;bottom:16px;z-index:2000;display:flex;
  gap:.5em;align-items:center;flex-wrap:wrap;max-width:min(560px,calc(100vw - 32px));
  padding:.5em .8em;border-radius:8px;background:#fff;color:#1f2933;
  box-shadow:0 2px 10px rgba(0,0,0,.18);font-size:.85rem;line-height:1.3}
.alteracoes-controle label{display:flex;gap:.45em;align-items:center;cursor:pointer;margin:0}
.alteracoes-controle input{width:1.1em;height:1.1em;accent-color:#00a37a}
.alteracoes-controle button{border:1px solid #c9d2d9;background:#f6f8fa;border-radius:6px;
  padding:.15em .6em;cursor:pointer;font-size:.85rem}
.alteracoes-controle .legenda span{padding:0 .35em;border-radius:3px;margin-left:.25em}
.marcar-alteracoes .alteracao-nova,.alteracoes-controle .leg-nova{background:#e3f6ee;
  box-shadow:-4px 0 0 #00a37a}
.marcar-alteracoes .alteracao-modificada,.alteracoes-controle .leg-mod{background:#fff4d6;
  box-shadow:-4px 0 0 #e0a100}
.alteracao-removida{display:none}
.marcar-alteracoes .alteracao-removida{display:revert;background:#fde8e8;
  box-shadow:-4px 0 0 #d64545;text-decoration:line-through;color:#7a2e2e}
.alteracoes-controle .leg-rem{background:#fde8e8}
.alteracoes-controle .legenda span{white-space:nowrap;display:inline-block;margin-top:.2em}
.marcar-alteracoes pre.alteracao-nova{outline:3px solid #00a37a}
.marcar-alteracoes pre.alteracao-modificada{outline:3px solid #e0a100}
.marcar-alteracoes pre.alteracao-removida{outline:3px solid #d64545;opacity:.55}
.marcar-alteracoes tr.alteracao-nova>td,.marcar-alteracoes tr.alteracao-modificada>td,
.marcar-alteracoes tr.alteracao-removida>td{background:inherit}
.alteracao-foco{outline:3px solid #1f6feb;outline-offset:2px}
@media print{.alteracoes-controle{display:none}}
</style>
"""

JS = r"""
<script id="marcar-alteracoes-js">
{
  const SEL = 'h1,h2,h3,h4,h5,h6,p,pre,tr,dt,dd,figcaption,li';
  const IGNORAR = '.header-section-number,.chapter-number,.anchorjs-link,.code-copy-button,.alteracoes-controle';
  const info = JSON.parse(document.getElementById('marcar-alteracoes-info').textContent);
  const main = document.getElementById('quarto-document-content');
  const tpl = document.getElementById('pagina-publicada');

  const folhas = raiz => [...raiz.querySelectorAll(SEL)]
    .filter(e => !e.querySelector(SEL) && !e.closest('.alteracoes-controle'));
  const texto = e => {
    const c = e.cloneNode(true);
    c.querySelectorAll(IGNORAR).forEach(x => x.remove());
    return c.textContent.replace(/\s+/g, ' ').trim();
  };

  const novos = folhas(main);
  const antigos = info.publicada ? folhas(tpl.content) : [];
  const a = antigos.map(texto), b = novos.map(texto);

  // maior subsequência comum dos textos dos blocos
  const n = a.length, m = b.length;
  const t = Array.from({length: n + 1}, () => new Uint16Array(m + 1));
  for (let i = n - 1; i >= 0; i--)
    for (let j = m - 1; j >= 0; j--)
      t[i][j] = a[i] === b[j] ? t[i + 1][j + 1] + 1 : Math.max(t[i + 1][j], t[i][j + 1]);
  const ops = [];
  let i = 0, j = 0;
  while (i < n || j < m) {
    if (i < n && j < m && a[i] === b[j]) { ops.push(['=', i++, j++]); }
    else if (j < m && (i === n || t[i][j + 1] >= t[i + 1][j])) { ops.push(['+', null, j++]); }
    else { ops.push(['-', i++, null]); }
  }

  const removido = (velho, ancora) => {
    let el;
    if (ancora && ancora.tagName === 'TR') {
      if (velho.tagName === 'TR') el = velho.cloneNode(true);
      else {
        el = document.createElement('tr');
        const td = el.appendChild(document.createElement('td'));
        td.colSpan = ancora.cells.length || 1;
        td.textContent = texto(velho);
      }
    } else if (velho.tagName === 'TR') {
      el = document.createElement('p');
      el.textContent = [...velho.cells].map(texto).join(' | ');
    } else if (ancora && ancora.tagName === 'LI' && velho.tagName !== 'LI') {
      el = document.createElement('li');
      el.append(velho.cloneNode(true));
    } else if (/^(LI|DT|DD)$/.test(velho.tagName) && !(ancora && ancora.tagName === velho.tagName)) {
      el = document.createElement('div');
      el.innerHTML = velho.innerHTML;
    } else {
      el = velho.cloneNode(true);
    }
    el.removeAttribute('id');
    el.querySelectorAll('[id]').forEach(x => x.removeAttribute('id'));
    el.classList.add('alteracao-removida');
    return el;
  };

  // agrupa as operações em trechos entre blocos iguais
  let k = 0;
  while (k < ops.length) {
    if (ops[k][0] === '=') { k++; continue; }
    const ini = k;
    while (k < ops.length && ops[k][0] !== '=') k++;
    const trecho = ops.slice(ini, k);
    const inc = trecho.filter(o => o[0] === '+').map(o => novos[o[2]]);
    const exc = trecho.filter(o => o[0] === '-').map(o => antigos[o[1]]);
    inc.forEach(e => e.classList.add(exc.length ? 'alteracao-modificada' : 'alteracao-nova'));
    if (exc.length) {
      const depois = k < ops.length ? novos[ops[k][2]] : null;
      const ancora = inc[0] || depois;
      exc.forEach(v => {
        if (ancora) ancora.before(removido(v, ancora));
        else if (novos.length) novos[novos.length - 1].after(removido(v, novos[novos.length - 1]));
      });
    }
  }

  const marcados = [...main.querySelectorAll('.alteracao-nova,.alteracao-modificada,.alteracao-removida')];
  const cont = s => main.querySelectorAll(s).length;
  const caixa = document.createElement('div');
  caixa.className = 'alteracoes-controle';
  caixa.innerHTML =
    '<label><input type="checkbox" id="mostrar-alteracoes" checked> ' +
    'Marcar alterações em relação à página publicada</label>' +
    '<span class="legenda"></span>' +
    '<button type="button" data-passo="-1" aria-label="Alteração anterior">&#9650;</button>' +
    '<button type="button" data-passo="1" aria-label="Próxima alteração">&#9660;</button>';
  const legenda = caixa.querySelector('.legenda');
  legenda.textContent = info.publicada ? `(${info.publicada})` : '(página ainda não publicada: tudo é novo)';
  [['leg-nova', cont('.alteracao-nova'), 'novos'],
   ['leg-mod', cont('.alteracao-modificada'), 'alterados'],
   ['leg-rem', cont('.alteracao-removida'), 'removidos']].forEach(([c, q, r]) => {
    const s = legenda.appendChild(document.createElement('span'));
    s.className = c;
    s.textContent = `${q} ${r}`;
  });
  document.body.append(caixa);

  const caixaSel = caixa.querySelector('input');
  const aplicar = () => document.body.classList.toggle('marcar-alteracoes', caixaSel.checked);
  caixaSel.addEventListener('change', aplicar);
  aplicar();

  let atual = -1;
  caixa.querySelectorAll('button').forEach(bt => bt.addEventListener('click', () => {
    if (!marcados.length) return;
    if (!caixaSel.checked) { caixaSel.checked = true; aplicar(); }
    marcados[atual]?.classList.remove('alteracao-foco');
    atual = (atual + Number(bt.dataset.passo) + marcados.length) % marcados.length;
    const alvo = marcados[atual];
    alvo.classList.add('alteracao-foco');
    alvo.scrollIntoView({block: 'center', behavior: 'smooth'});
  }));
}
</script>
"""


def ler_publicada(origem: str) -> tuple[str | None, str]:
    """(HTML da página publicada ou None, descrição da origem para a legenda)"""
    if re.match(r"https?://", origem):
        try:
            with urllib.request.urlopen(origem, timeout=30) as r:
                return r.read().decode("utf-8"), f"publicada em {origem}"
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None, ""
            raise
    if ":" in origem and not origem.startswith("/"):
        ref, caminho = origem.split(":", 1)
        if subprocess.run(["git", "rev-parse", "--verify", "-q", ref], capture_output=True, check=False).returncode:
            raise SystemExit(f"Ref {ref} não encontrado: rode dentro do repositório (e faça git fetch antes).")
        existe = subprocess.run(["git", "cat-file", "-e", f"{ref}:{caminho}"], capture_output=True, check=False)
        if existe.returncode:
            return None, ""  # a página ainda não foi publicada
        r = subprocess.run(["git", "show", f"{ref}:{caminho}"], capture_output=True, text=True, check=True)
        data = subprocess.run(
            ["git", "log", "-1", "--format=%cd", "--date=format:%d/%m/%Y %H:%M", ref],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        return r.stdout, f"versão de {ref}, publicada em {data}"
    with open(origem, encoding="utf-8") as f:
        return f.read(), f"versão de {origem}"


def conteudo_principal(html: str) -> str:
    m = ABRE_MAIN.search(html)
    fim = html.rfind("</main>")
    if not m or fim < m.end():
        raise SystemExit('Página sem <main id="quarto-document-content">: é um HTML do Quarto?')
    return html[m.end() : fim]


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("nova", help="HTML renderizado da versão do PR")
    p.add_argument("saida", help="HTML marcado a gravar")
    p.add_argument("--publicada", required=True, help="<ref>:<caminho>, URL ou arquivo da página publicada")
    a = p.parse_args()

    with open(a.nova, encoding="utf-8") as f:
        html = f.read()
    conteudo_principal(html)  # confere que é uma página do Quarto
    publicada, origem = ler_publicada(a.publicada)
    corpo = conteudo_principal(publicada).replace("</template", "<\\/template") if publicada else ""

    info = json.dumps({"publicada": origem if publicada is not None else None}, ensure_ascii=False)
    info_json = info.replace("</", "<\\/")
    injetar = (
        f'<template id="pagina-publicada">{corpo}</template>\n'
        f'<script type="application/json" id="marcar-alteracoes-info">{info_json}</script>\n' + JS
    )
    html = html.replace("</head>", CSS + "</head>", 1)
    i = html.rfind("</body>")
    html = html[:i] + injetar + html[i:]
    with open(a.saida, "w", encoding="utf-8") as f:
        f.write(html)

    print(f"{a.saida}: " + (origem if publicada is not None else "página ainda não publicada (tudo novo)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
