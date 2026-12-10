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
}

for coluna, comentario in comentarios.items():
    comentario_sql = comentario.replace("'", "''")
    spark.sql(
        f"COMMENT ON COLUMN {TABELA_SILVER}.{coluna} IS '{comentario_sql}'"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Processamento incremental da Bronze
# MAGIC
# MAGIC A leitura usa Structured Streaming sobre a tabela Delta Bronze. O checkpoint registra
# MAGIC o avanço da leitura: na primeira execução, os dados já existentes são processados;
# MAGIC nas próximas, somente novas linhas adicionadas à Bronze são entregues ao notebook.
# MAGIC
# MAGIC A ingestão incremental da Landing continua sendo responsabilidade do Auto Loader no
# MAGIC notebook Bronze. Este checkpoint é independente e controla o avanço Bronze → Silver.

# COMMAND ----------

# O checkpoint deve ficar em um caminho persistente de Volume do Unity Catalog.
CHECKPOINT_SILVER = (
    f"/Volumes/{CATALOGO}/bronze/checkpoints/despesas_ceap_silver"
)

colunas_negocio = [
    "id_deputado", "ano", "mes", "documento_fornecedor",
    "codigo_documento", "codigo_lote", "codigo_tipo_documento",
    "data_documento", "nome_fornecedor", "numero_documento",
    "numero_ressarcimento", "parcela", "tipo_despesa",
    "tipo_documento", "url_documento", "valor_documento",
    "valor_glosa", "valor_liquido"
]

colunas_silver = [field.name for field in schema_silver.fields]
lista_colunas = ", ".join(colunas_silver)
lista_valores = ", ".join([f"s.{c}" for c in colunas_silver])
updates = ", ".join(
    [f"t.{c} = s.{c}" for c in colunas_silver if c != "chave_registro"]
)

def processar_lote_silver(batch_df, batch_id):
    """Transforma e aplica na Silver somente as linhas do micro-lote recebido."""
    if batch_df.isEmpty():
        print(f"Micro-lote {batch_id}: sem registros.")
        return

    despesas_raw = (
        batch_df
        .select(
            F.explode("dados").alias("d"),
            F.col("_ingested_at"),
            F.col("_source_file")
        )
        .select(
            F.regexp_extract("_source_file", r"deputado_id=(\d+)", 1).alias("id_deputado"),
            F.col("d.ano").cast("int").alias("ano"),
            F.col("d.mes").cast("int").alias("mes"),
            F.trim(F.col("d.cnpjCpfFornecedor")).alias("documento_fornecedor"),
            F.trim(F.col("d.codDocumento")).alias("codigo_documento"),
            F.col("d.codLote").cast("string").alias("codigo_lote"),
            F.col("d.codTipoDocumento").cast("int").alias("codigo_tipo_documento"),
            F.to_date(F.to_timestamp("d.dataDocumento")).alias("data_documento"),
            F.trim(F.col("d.nomeFornecedor")).alias("nome_fornecedor"),
            F.trim(F.col("d.numDocumento")).alias("numero_documento"),
            F.trim(F.col("d.numRessarcimento")).alias("numero_ressarcimento"),
            F.col("d.parcela").cast("int").alias("parcela"),
            F.trim(F.col("d.tipoDespesa")).alias("tipo_despesa"),
            F.trim(F.col("d.tipoDocumento")).alias("tipo_documento"),
            F.trim(F.col("d.urlDocumento")).alias("url_documento"),
            F.col("d.valorDocumento").cast("decimal(18,2)").alias("valor_documento"),
            F.col("d.valorGlosa").cast("decimal(18,2)").alias("valor_glosa"),
            F.col("d.valorLiquido").cast("decimal(18,2)").alias("valor_liquido"),
            F.col("_ingested_at").alias("_observado_em"),
            F.col("_source_file").alias("_arquivo_origem")
        )
    )

    # Strings vazias passam a NULL; não inventamos valores para campos ausentes.
    for coluna in [
        "id_deputado", "documento_fornecedor", "codigo_documento",
        "codigo_lote", "nome_fornecedor", "numero_documento",
        "numero_ressarcimento", "tipo_despesa", "tipo_documento",
        "url_documento"
    ]:
        despesas_raw = despesas_raw.withColumn(
            coluna,
            F.when(F.length(F.trim(F.col(coluna))) == 0, F.lit(None))
             .otherwise(F.trim(F.col(coluna)))
        )

    total_lido = despesas_raw.count()

    despesas_validas = despesas_raw.filter(
        F.col("id_deputado").isNotNull() &
        F.col("ano").isNotNull() &
        F.col("mes").between(1, 12)
    )

    total_validas = despesas_validas.count()
    total_invalidos = total_lido - total_validas

    despesas_com_hash = despesas_validas.withColumn(
        "chave_registro",
        F.sha2(
            F.to_json(
                F.struct(*[F.col(c).alias(c) for c in colunas_negocio]),
                options={"ignoreNullFields": "false"}
            ),
            256
        )
    )

    janela = Window.partitionBy("chave_registro").orderBy(
        F.col("_observado_em").desc_nulls_last(),
        F.col("_arquivo_origem").desc_nulls_last()
    )

    despesas_deduplicadas = (
        despesas_com_hash
        .withColumn("_rn", F.row_number().over(janela))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    total_preparado = despesas_deduplicadas.count()
    total_chaves = despesas_deduplicadas.select("chave_registro").distinct().count()

    if total_chaves != total_preparado:
        raise RuntimeError(
            f"Micro-lote {batch_id}: chave_registro não está única."
        )

    if despesas_deduplicadas.filter(
        F.col("chave_registro").isNull()
    ).limit(1).count() > 0:
        raise RuntimeError(
            f"Micro-lote {batch_id}: existem registros sem chave_registro."
        )

    lote_silver = despesas_deduplicadas.select(*colunas_silver)
    lote_silver.createOrReplaceTempView("vw_despesas_silver_lote")

    spark.sql(f"""
        MERGE INTO {TABELA_SILVER} AS t
        USING vw_despesas_silver_lote AS s
        ON t.chave_registro = s.chave_registro
        WHEN MATCHED AND s._observado_em > t._observado_em THEN
          UPDATE SET {updates}
        WHEN NOT MATCHED THEN
          INSERT ({lista_colunas})
          VALUES ({lista_valores})
    """)

    print(
        f"Micro-lote {batch_id} concluído | "
        f"Lidos: {total_lido} | "
        f"Inválidos: {total_invalidos} | "
        f"Válidos: {total_validas} | "
        f"Após deduplicação: {total_preparado}"
    )

# A leitura em streaming mantém o estado entre execuções por meio do checkpoint.
bronze_stream = spark.readStream.table(TABELA_BRONZE)

consulta_silver = (
    bronze_stream.writeStream
    .foreachBatch(processar_lote_silver)
    .option("checkpointLocation", CHECKPOINT_SILVER)
    .trigger(availableNow=True)
    .start()
)

consulta_silver.awaitTermination()

print("Processamento incremental Bronze → Silver concluído.")

# COMMAND ----------

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Conferências da Silver

# COMMAND ----------

silver_periodo = spark.table(TABELA_SILVER).filter(F.col("ano") == ANO)

if MES != "todos":
    silver_periodo = silver_periodo.filter(F.col("mes") == int(MES))

print(f"Registros Silver para {ANO}/{MES}: {silver_periodo.count()}")

display(
    silver_periodo
    .groupBy("ano", "mes")
    .agg(
        F.count("*").alias("quantidade_despesas"),
        F.countDistinct("chave_registro").alias("chaves_distintas"),
        F.sum("valor_documento").alias("total_valor_documento"),
        F.sum("valor_glosa").alias("total_glosa"),
        F.sum("valor_liquido").alias("total_valor_liquido")
    )
    .orderBy("ano", "mes")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Data Quality: contagem de violações

# COMMAND ----------

regras_dq = [
    ("chave_registro nula", F.col("chave_registro").isNull()),
    ("id_deputado nulo", F.col("id_deputado").isNull()),
    ("ano nulo", F.col("ano").isNull()),
    ("mes fora de 1 a 12", F.col("mes").isNull() | (~F.col("mes").between(1, 12))),
    ("valor_liquido nulo", F.col("valor_liquido").isNull()),
]

linhas_dq = []
for nome_regra, condicao in regras_dq:
    qtd = silver_periodo.filter(condicao).count()
    linhas_dq.append((nome_regra, qtd))

dq_df = spark.createDataFrame(linhas_dq, ["regra", "quantidade_violacoes"])
display(dq_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Teste de incrementalidade e idempotência
# MAGIC
# MAGIC Execute o notebook novamente sem adicionar dados à Bronze: o checkpoint não deve entregar novos registros. Depois, adicione um novo arquivo à Landing, execute Bronze e Silver e confirme que somente os novos registros avançaram. O MERGE continua protegendo contra repetições de conteúdo.

# COMMAND ----------

print("Silver pronta. Confira os logs dos micro-lotes e a contagem do período para validar a incrementalidade.")