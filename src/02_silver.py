# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_silver · Câmara dos Deputados
# MAGIC
# MAGIC **Projeto final · Bronze → Silver**
# MAGIC
# MAGIC Este notebook transforma as respostas brutas da API em uma tabela analítica, com uma linha por despesa.
# MAGIC
# MAGIC **Decisão de identificação:** a API não forneceu, nos campos inspecionados, um identificador estável e inequívoco para todas as despesas nem um campo de versão/última atualização. Por isso, `chave_registro` é uma impressão digital SHA-256 dos campos de negócio normalizados. Ela permite deduplicar registros idênticos e tornar o MERGE idempotente. Se uma despesa for alterada na origem, seu conteúdo/hash muda e ela será registrada como uma nova versão observada; não afirmamos que isso substitui um identificador imutável da Câmara.
# MAGIC
# MAGIC **Duplicidades observadas na amostra completa de Bronze:** 235.726 despesas extraídas, 235.682 combinações distintas de campos de negócio e 44 repetições exatas. A deduplicação remove somente essas repetições exatas.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DateType, DecimalType, TimestampType
)
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parâmetros

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano")
dbutils.widgets.dropdown(
    "mes", "todos",
    ["todos", "01", "02", "03", "04", "05", "06",
     "07", "08", "09", "10", "11", "12"],
    "Mês"
)

ANO = int(dbutils.widgets.get("ano"))
MES = dbutils.widgets.get("mes")

if ANO < 2008:
    raise ValueError("Ano inválido para o período histórico da CEAP.")
if MES != "todos" and MES not in [f"{m:02d}" for m in range(1, 13)]:
    raise ValueError("Mês inválido. Use 'todos' ou um mês de 01 a 12.")

CATALOGO = "camara_deputados"
TABELA_BRONZE = f"{CATALOGO}.bronze.despesas_ceap_raw"
TABELA_SILVER = f"{CATALOGO}.silver.despesas_ceap"

print(f"Processamento Silver: ano={ANO}, mês={MES}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Contrato explícito da Silver
# MAGIC
# MAGIC Uma linha representa uma despesa individual da CEAP. Identificadores e documentos são STRING para preservar zeros à esquerda. Valores monetários usam DECIMAL(18,2).

# COMMAND ----------

schema_silver = StructType([
    StructField("chave_registro", StringType(), False),
    StructField("id_deputado", StringType(), True),
    StructField("ano", IntegerType(), True),
    StructField("mes", IntegerType(), True),
    StructField("documento_fornecedor", StringType(), True),
    StructField("codigo_documento", StringType(), True),
    StructField("codigo_lote", StringType(), True),
    StructField("codigo_tipo_documento", IntegerType(), True),
    StructField("data_documento", DateType(), True),
    StructField("nome_fornecedor", StringType(), True),
    StructField("numero_documento", StringType(), True),
    StructField("numero_ressarcimento", StringType(), True),
    StructField("parcela", IntegerType(), True),
    StructField("tipo_despesa", StringType(), True),
    StructField("tipo_documento", StringType(), True),
    StructField("url_documento", StringType(), True),
    StructField("valor_documento", DecimalType(18, 2), True),
    StructField("valor_glosa", DecimalType(18, 2), True),
    StructField("valor_liquido", DecimalType(18, 2), True),
    StructField("_observado_em", TimestampType(), True),
    StructField("_arquivo_origem", StringType(), True),
])

if not spark.catalog.tableExists(TABELA_SILVER):
    (spark.createDataFrame([], schema_silver)
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(TABELA_SILVER))
    print(f"Tabela criada: {TABELA_SILVER}")
else:
    print(f"Tabela já existe: {TABELA_SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Comentários das colunas
# MAGIC
# MAGIC Os comentários documentam o significado dos campos diretamente no catálogo.

# COMMAND ----------

comentarios = {
    "chave_registro": "Hash SHA-256 dos campos de negócio normalizados; identifica uma versão de conteúdo da despesa.",
    "id_deputado": "Identificador do deputado obtido do caminho do arquivo Landing.",
    "ano": "Ano de referência da despesa.",
    "mes": "Mês de referência da despesa, de 1 a 12.",
    "documento_fornecedor": "CPF ou CNPJ do fornecedor, quando informado pela API.",
    "codigo_documento": "Código do documento informado pela API.",
    "codigo_lote": "Código do lote informado pela API.",
    "codigo_tipo_documento": "Código numérico do tipo de documento.",
    "data_documento": "Data do documento fiscal ou comprovante.",
    "nome_fornecedor": "Nome do fornecedor informado pela API.",
    "numero_documento": "Número do documento ou comprovante.",
    "numero_ressarcimento": "Número do ressarcimento, quando informado.",
    "parcela": "Número da parcela, quando aplicável.",
    "tipo_despesa": "Descrição da categoria da despesa da CEAP.",
    "tipo_documento": "Descrição do tipo de documento comprobatório.",
    "url_documento": "Endereço do documento comprobatório, quando disponibilizado.",
    "valor_documento": "Valor bruto do documento, em reais.",
    "valor_glosa": "Valor glosado, em reais.",
    "valor_liquido": "Valor líquido informado pela API, em reais.",
    "_observado_em": "Data e hora em que o registro foi observado na ingestão Bronze; não é uma data de atualização da fonte.",
    "_arquivo_origem": "Caminho do arquivo JSON de origem na Landing.",