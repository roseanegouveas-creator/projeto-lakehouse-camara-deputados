# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01_bronze_ingestao · Câmara dos Deputados
# MAGIC
# MAGIC **Projeto final · API Dados Abertos da Câmara · API → Landing → Bronze**
# MAGIC
# MAGIC | Item | Definição |
# MAGIC |---|---|
# MAGIC | Parâmetros | `ano`, `mes` (`01` a `12` ou `todos`), `extrair` (`sim` ou `nao`) |
# MAGIC | API | `GET /deputados` e `GET /deputados/{id}/despesas` |
# MAGIC | Landing | `/Volumes/camara_deputados/bronze/landing/despesas/ano=AAAA/mes=MM/` |
# MAGIC | Bronze | `camara_deputados.bronze.despesas_ceap_raw` |
# MAGIC | Checkpoint | `/Volumes/camara_deputados/bronze/checkpoints/despesas_ceap_raw` |
# MAGIC
# MAGIC Este notebook executa somente a camada Bronze. Com `extrair=sim`, consulta a API e salva apenas snapshots novos ou revisados na Landing; com `extrair=nao`, pula a API e processa arquivos ainda não identificados pelo checkpoint do Auto Loader.
# MAGIC
# MAGIC A tabela Bronze mantém a estrutura de resposta da API (`dados` e `links`) sem normalizar as despesas. A abertura de `dados` em uma linha por despesa e a padronização dos campos ficam para a Silver.

# COMMAND ----------

import os
import time
import json
import hashlib
from urllib.parse import urlparse, parse_qs

import requests
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configurações e parâmetros
# MAGIC
# MAGIC A API permite no máximo 100 itens por página. A paginação será controlada pelos links `rel=next` retornados pela própria API.
# MAGIC
# MAGIC Para `mes=todos`, o notebook faz uma consulta por mês. Isso permite organizar os arquivos na Landing por ano e mês e também facilita reprocessamentos pontuais.

# COMMAND ----------

BASE_URL = "https://dadosabertos.camara.leg.br/api/v2"

CATALOGO = "camara_deputados"
SCHEMA_BRONZE = f"{CATALOGO}.bronze"
TABELA = f"{SCHEMA_BRONZE}.despesas_ceap_raw"

LANDING_BASE = f"/Volumes/{CATALOGO}/bronze/landing/despesas"
CHECKPOINT = f"/Volumes/{CATALOGO}/bronze/checkpoints/despesas_ceap_raw"

ITENS_POR_PAGINA = 100
TIMEOUT_SEGUNDOS = 60
TENTATIVAS = 5
PAUSA_ENTRE_REQUISICOES = 0.15

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano da despesa")
dbutils.widgets.dropdown(
    "mes",
    "todos",
    ["todos", "01", "02", "03", "04", "05", "06",
     "07", "08", "09", "10", "11", "12"],
    "Mês da despesa"
)
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"], "Consultar API?")

ANO = int(dbutils.widgets.get("ano"))
MES = dbutils.widgets.get("mes")
EXTRAIR = dbutils.widgets.get("extrair") == "sim"

if ANO < 2008:
    raise ValueError("A série histórica da Cota Parlamentar disponibilizada nos arquivos começa em 2008. Confirme o ano escolhido.")

if MES != "todos" and MES not in [f"{m:02d}" for m in range(1, 13)]:
    raise ValueError("Mês inválido. Use 'todos' ou um mês de 01 a 12.")

MESES = list(range(1, 13)) if MES == "todos" else [int(MES)]

print(f"Ano: {ANO}")
print(f"Mês: {MES}")
print(f"Extrair da API: {EXTRAIR}")
print(f"Landing: {LANDING_BASE}")
print(f"Tabela Bronze: {TABELA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Função de chamada à API
# MAGIC
# MAGIC Repetimos a requisição em erros temporários (429 e 5xx), usando espera exponencial. Outros erros HTTP interrompem a execução porque normalmente indicam parâmetros ou chamadas inválidas.

# COMMAND ----------

session = requests.Session()
session.headers.update({
    "Accept": "application/json",
    "User-Agent": "Projeto-Lakehouse-CamaraDeputados/1.0"
})

def requisitar(url, params=None):
    for tentativa in range(TENTATIVAS):
        try:
            resposta = session.get(
                url,
                params=params,
                timeout=TIMEOUT_SEGUNDOS
            )

            if resposta.status_code == 429 or resposta.status_code >= 500:
                espera = 2 ** tentativa
                print(f"HTTP {resposta.status_code}. Nova tentativa em {espera}s.")
                time.sleep(espera)
                continue

            resposta.raise_for_status()
            return resposta

        except requests.RequestException:
            if tentativa == TENTATIVAS - 1:
                raise
            espera = 2 ** tentativa
            print(f"Falha temporária na requisição. Nova tentativa em {espera}s.")
            time.sleep(espera)

    raise RuntimeError(f"Não foi possível concluir a requisição: {url}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Descobrir os deputados que exerceram mandato no ano
# MAGIC
# MAGIC O endpoint `/deputados`, sem filtro de período, retorna por padrão apenas os deputados em exercício no momento da consulta. Por isso, informamos `dataInicio` e `dataFim` para recuperar os parlamentares que tiveram exercício durante o ano selecionado.
# MAGIC
# MAGIC A listagem também é paginada. Seguimos o link `rel=next` até não existir próxima página.

# COMMAND ----------

def obter_todos_os_deputados(ano):
    url = f"{BASE_URL}/deputados"
    params = {
        "dataInicio": f"{ano}-01-01",
        "dataFim": f"{ano}-12-31",
        "itens": ITENS_POR_PAGINA,
        "pagina": 1
    }

    deputados = []

    while url:
        resposta = requisitar(url, params=params)
        payload = resposta.json()

        deputados.extend(payload.get("dados", []))

        proximo = next(
            (link.get("href") for link in payload.get("links", [])
             if link.get("rel") == "next"),
            None
        )

        url = proximo
        params = None  # O link next já contém os parâmetros da página seguinte.
        time.sleep(PAUSA_ENTRE_REQUISICOES)

    # Remove IDs repetidos, mantendo a ordem recebida.
    unicos = {}
    for deputado in deputados:
        if deputado.get("id") is not None:
            unicos[int(deputado["id"])] = deputado

    resultado = list(unicos.values())
    print(f"Deputados encontrados no período de {ano}: {len(resultado)}")
    return resultado

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Extração das despesas: API → Landing
# MAGIC
# MAGIC Para cada deputado e mês, consultamos `/deputados/{id}/despesas`. Cada página retornada é salva como JSON original, sem transformar os campos.
# MAGIC
# MAGIC O caminho contém ano, mês, deputado, página e hash SHA-256 do conteúdo. Se a resposta da API for idêntica à que já está na Landing, o arquivo não é gravado novamente. Se o conteúdo mudar, um novo snapshot imutável é criado.

# COMMAND ----------

def salvar_resposta_json(conteudo, caminho):
    """Salva o JSON original somente quando o snapshot ainda não existe."""
    os.makedirs(os.path.dirname(caminho), exist_ok=True)
    with open(caminho, "wb") as arquivo:
        arquivo.write(conteudo)


def calcular_hash_snapshot(payload):
    """Gera hash estável do conteúdo JSON, ignorando diferenças de formatação."""
    conteudo_canonico = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(conteudo_canonico).hexdigest()


def snapshot_ja_existe(pasta_deputado, pagina, hash_atual):
    """
    Verifica o snapshot no padrão novo e também arquivos do padrão antigo
    (run_id=.../pagina=NNNN.json), evitando duplicar a carga já existente.
    """
    nome_novo = f"pagina={pagina:04d}_{hash_atual}.json"
    caminho_novo = os.path.join(pasta_deputado, nome_novo)

    if os.path.exists(caminho_novo):
        return True

    if not os.path.exists(pasta_deputado):
        return False

    nome_legado = f"pagina={pagina:04d}.json"

    for raiz, _, arquivos in os.walk(pasta_deputado):
        for nome_arquivo in arquivos:
            if nome_arquivo == nome_legado:
                caminho_legado = os.path.join(raiz, nome_arquivo)
                with open(caminho_legado, "r", encoding="utf-8") as arquivo:
                    payload_existente = json.load(arquivo)

                if calcular_hash_snapshot(payload_existente) == hash_atual:
                    return True

    return False


def extrair_despesas_deputado_mes(deputado_id, ano, mes):
    url = f"{BASE_URL}/deputados/{deputado_id}/despesas"
    params = {
        "ano": ano,
        "mes": mes,
        "itens": ITENS_POR_PAGINA,
        "pagina": 1
    }

    snapshots_novos = 0
    snapshots_inalterados = 0
    despesas_recebidas = 0
    pagina_numero = 1

    while url:
        resposta = requisitar(url, params=params)
        payload = resposta.json()
        dados = payload.get("dados", [])

        # Não cria arquivo para páginas sem despesas.
        if dados:
            hash_snapshot = calcular_hash_snapshot(payload)
            pasta_deputado = (
                f"{LANDING_BASE}/ano={ano}/mes={mes:02d}/"
                f"deputado_id={deputado_id}/"
            )
            caminho = (
                f"{pasta_deputado}"
                f"pagina={pagina_numero:04d}_{hash_snapshot}.json"
            )

            if snapshot_ja_existe(pasta_deputado, pagina_numero, hash_snapshot):
                snapshots_inalterados += 1
            else:
                salvar_resposta_json(resposta.content, caminho)
                snapshots_novos += 1

            despesas_recebidas += len(dados)

        proximo = next(
            (link.get("href") for link in payload.get("links", [])
             if link.get("rel") == "next"),
            None
        )

        url = proximo
        params = None
        pagina_numero += 1
        time.sleep(PAUSA_ENTRE_REQUISICOES)

    return snapshots_novos, snapshots_inalterados, despesas_recebidas

# COMMAND ----------

# MAGIC %md
# MAGIC ### Executar a extração
# MAGIC
# MAGIC Primeiro obtemos a lista de deputados uma única vez para o ano. Depois percorremos os meses selecionados e todos os deputados.

# COMMAND ----------

if EXTRAIR:
    deputados = obter_todos_os_deputados(ANO)

    if not deputados:
        raise RuntimeError(f"A API não retornou deputados para o ano {ANO}.")

    resumo_extracao = []

    for mes_atual in MESES:
        total_snapshots_novos = 0
        total_snapshots_inalterados = 0
        total_despesas = 0
        falhas = []

        print(f"\nIniciando {ANO}-{mes_atual:02d}")

        for indice, deputado in enumerate(deputados, start=1):
            deputado_id = int(deputado["id"])

            try:
                novos, inalterados, despesas = extrair_despesas_deputado_mes(
                    deputado_id,
                    ANO,
                    mes_atual
                )
                total_snapshots_novos += novos
                total_snapshots_inalterados += inalterados
                total_despesas += despesas

            except Exception as erro:
                falhas.append((deputado_id, str(erro)))
                print(f"Falha deputado {deputado_id}: {erro}")

            if indice % 50 == 0:
                print(
                    f"  Processados {indice}/{len(deputados)} deputados | "
                    f"despesas recebidas: {total_despesas}"
                )

        resumo_extracao.append({
            "ano": ANO,
            "mes": mes_atual,
            "snapshots_novos": total_snapshots_novos,
            "snapshots_inalterados": total_snapshots_inalterados,
            "despesas_consultadas": total_despesas,
            "deputados_com_falha": len(falhas)
        })

        print(
            f"Concluído {ANO}-{mes_atual:02d}: "
            f"{total_despesas} despesas consultadas | "
            f"{total_snapshots_novos} snapshots novos | "
            f"{total_snapshots_inalterados} snapshots já existentes."
        )

        if falhas:
            print(f"Falhas neste mês ({len(falhas)}): {falhas[:10]}")
            raise RuntimeError(
                f"A extração de {ANO}-{mes_atual:02d} teve "
                f"{len(falhas)} deputado(s) com falha. "
                "Corrija/reexecute antes de considerar a carga completa."
            )

    display(spark.createDataFrame(resumo_extracao))
else:
    print("extrair=nao: pulando chamadas à API e usando os arquivos já existentes na Landing.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Landing → Bronze com Auto Loader
# MAGIC
# MAGIC O Auto Loader lê cada arquivo JSON como um registro de resposta da API. A coluna `dados` permanece como array/estrutura aninhada nesta camada. A Silver será responsável por explodir esse array para obter uma linha por despesa.
# MAGIC
# MAGIC `cloudFiles.schemaLocation` guarda o esquema inferido pelo Auto Loader. `checkpointLocation` guarda o progresso da leitura incremental.

# COMMAND ----------

def carregar_bronze(landing_path, tabela, checkpoint_path):
    existe = spark.catalog.tableExists(tabela)
    linhas_antes = spark.table(tabela).count() if existe else 0

    (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("multiLine", "true")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaLocation", f"{checkpoint_path}/_schema")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("cloudFiles.partitionColumns", "ano,mes")
            .load(landing_path)
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream
            .option("checkpointLocation", checkpoint_path)
            .trigger(availableNow=True)
            .toTable(tabela)
    ).awaitTermination()

    total = spark.table(tabela).count()
    print(f"Tabela: {tabela}")
    print(f"Linhas antes: {linhas_antes}")
    print(f"Linhas depois: {total}")
    print(f"Linhas adicionadas nesta execução: {total - linhas_antes}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Executar a carga
# MAGIC
# MAGIC A tabela será criada automaticamente pelo `toTable()` na primeira execução, usando o esquema inferido dos JSONs.

# COMMAND ----------

if not os.path.exists(LANDING_BASE):
    raise FileNotFoundError(
        f"Landing não encontrada: {LANDING_BASE}. "
        "Execute com extrair=sim ou confirme os arquivos existentes."
    )

carregar_bronze(
    LANDING_BASE,
    TABELA,
    CHECKPOINT
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Conferências da Bronze

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT
            ano,
            mes,
            COUNT(*) AS respostas_api,
            SUM(size(dados)) AS despesas_nas_respostas,
            MIN(_ingested_at) AS primeira_ingestao,
            MAX(_ingested_at) AS ultima_ingestao
        FROM {TABELA}
        GROUP BY ano, mes
        ORDER BY ano, mes
    """)
)

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT
            _source_file,
            size(dados) AS quantidade_despesas,
            _ingested_at
        FROM {TABELA}
        ORDER BY _ingested_at DESC
        LIMIT 20
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Observações importantes
# MAGIC
# MAGIC - Esta tabela é Bronze: preserva a resposta original da API e não representa ainda uma linha por despesa.
# MAGIC - A API limita a quantidade de itens por página a 100; o notebook segue a paginação pelos links `next`.
# MAGIC - Para `mes=todos`, a extração é feita mês a mês.
# MAGIC - O hash SHA-256 evita gravar novamente snapshots idênticos. Alterações no conteúdo geram novos arquivos, preservando snapshots anteriores na Landing.
# MAGIC - O Auto Loader processa somente arquivos ainda não registrados no checkpoint. Não apague o checkpoint para uma execução comum: isso pode fazer os arquivos serem lidos novamente.
# MAGIC - A lista de deputados é consultada com `dataInicio` e `dataFim` do ano escolhido para incluir parlamentares que exerceram mandato naquele intervalo, não apenas os atuais.
# MAGIC - O total de despesas é conferido pelo número de itens presentes nos arrays `dados` das respostas carregadas. A validação de consistência detalhada e as regras de qualidade serão aprofundadas nas próximas etapas do projeto.