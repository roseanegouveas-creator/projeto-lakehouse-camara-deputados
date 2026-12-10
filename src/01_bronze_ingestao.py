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
