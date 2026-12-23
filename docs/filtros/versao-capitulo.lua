-- Carimbo de versão dos capítulos de pipeline (docs/pipelines/*.qmd).
--
-- Logo abaixo do título, informa:
--   * a data e o commit da última alteração do capítulo, contando o .qmd e os
--     arquivos que ele inclui (`{{< include ... >}}`), tirados do git na hora do render;
--   * o commit do código de que foi gerado o dicionário (ou o grafo),
--     lido do comentário "commit <sha>" que os scripts da skill documentar-pipeline
--     escrevem no topo dos arquivos gerados.
-- Se algum desses arquivos tiver alteração não commitada, o carimbo avisa.
-- Precisa do histórico do git: no GitHub Actions, checkout com fetch-depth: 0.

local function git(args)
  local ok, saida = pcall(pandoc.pipe, "git", args, "")
  if not ok then return nil end
  saida = saida:gsub("%s+$", "")
  if saida == "" then return nil end
  return saida
end

local function ler(caminho)
  local f = io.open(caminho, "r")
  if not f then return nil end
  local texto = f:read("a")
  f:close()
  return texto
end

local function data_br(iso)
  local a, m, d = iso:match("^(%d+)-(%d+)-(%d+)")
  if not a then return iso end
  return d .. "/" .. m .. "/" .. a
end

function Pandoc(doc)
  local entrada = quarto.doc.input_file
  if not entrada or not entrada:find("/pipelines/[^/]+%.qmd$") then return doc end

  local pasta = pandoc.path.directory(entrada)
  local fonte = ler(entrada) or ""
  local arquivos = { entrada }
  local sha_codigo, gerado = nil, nil
  for incluido in fonte:gmatch("{{<%s*include%s+([^%s>]+)%s*>}}") do
    local caminho = pandoc.path.join({ pasta, incluido })
    table.insert(arquivos, caminho)
    local texto = ler(caminho) or ""
    local sha = texto:match("commit (%x%x%x%x%x%x%x+)")
    if sha and not sha_codigo then
      sha_codigo = sha
      gerado = texto:find("gerar_linhagem", 1, true) and "Grafo gerado" or "Dicionário de dados gerado"
    end
  end

  local args_log = { "-C", pasta, "log", "-1", "--format=%H %cs", "--" }
  local args_status = { "-C", pasta, "status", "--porcelain", "--" }
  for _, a in ipairs(arquivos) do
    table.insert(args_log, a)
    table.insert(args_status, a)
  end
  local ultimo = git(args_log)
  local sujo = git(args_status) ~= nil

  local repo = "https://github.com/gestaogovbr/colibri"
  if doc.meta.book and doc.meta.book["repo-url"] then
    repo = pandoc.utils.stringify(doc.meta.book["repo-url"])
  end

  local partes = {}
  if ultimo then
    local sha, data = ultimo:match("^(%x+) (%S+)$")
    table.insert(partes, pandoc.Str("Atualizado em " .. data_br(data) .. ", no commit "))
    table.insert(partes, pandoc.Link(pandoc.Code(sha:sub(1, 7)), repo .. "/commit/" .. sha))
    table.insert(partes, pandoc.Str(" da documentação"))
  else
    table.insert(partes, pandoc.Str("Capítulo ainda sem commit"))
  end
  if sujo and ultimo then
    table.insert(partes, pandoc.Str(", com alterações ainda não commitadas"))
  end
  if sha_codigo then
    table.insert(partes, pandoc.Str(". " .. gerado .. " do código no commit "))
    table.insert(partes, pandoc.Link(pandoc.Code(sha_codigo:sub(1, 7)), repo .. "/tree/" .. sha_codigo))
  end
  table.insert(partes, pandoc.Str("."))

  local carimbo = pandoc.Div(pandoc.Para(partes), pandoc.Attr("", { "versao-capitulo" }))

  -- logo depois do título do capítulo (o primeiro cabeçalho de nível 1)
  for i, bloco in ipairs(doc.blocks) do
    if bloco.t == "Header" and bloco.level == 1 then
      doc.blocks:insert(i + 1, carimbo)
      return doc
    end
  end
  doc.blocks:insert(1, carimbo)
  return doc
end
