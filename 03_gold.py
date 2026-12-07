# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Projeto Lakehouse - Camara dos Deputados
# Camada Gold: metricas de negocio a partir da camada Silver
#
# Objetivo:
# Criar tabelas analiticas agregadas, documentadas e reconciliadas
# com a tabela Silver de despesas da CEAP.
#
# Grao das tabelas:
# 1. despesas_por_deputado: uma linha por deputado e ano.
# 2. despesas_por_categoria: uma linha por ano, mes e tipo de despesa.

# COMMAND ----------

# 1. Configuracao das tabelas de origem e destino

TABELA_SILVER = "camara_deputados.silver.despesas_ceap"
TABELA_GOLD_DEPUTADO = "camara_deputados.gold.despesas_por_deputado"
TABELA_GOLD_CATEGORIA = "camara_deputados.gold.despesas_por_categoria"

spark.sql("CREATE SCHEMA IF NOT EXISTS camara_deputados.gold")

if not spark.catalog.tableExists(TABELA_SILVER):
    raise ValueError(
        f"A tabela de origem {TABELA_SILVER} nao foi encontrada. "
        "Execute a camada Silver antes da Gold."
    )

print(f"Tabela de origem: {TABELA_SILVER}")

# COMMAND ----------

# 2. GOLD - Despesas por deputado
#
# Pergunta: Quanto cada deputado utilizou da verba parlamentar em cada ano?
# Grao: uma linha por id_deputado e ano.
#
# valor_liquido e agregado conforme registrado na Silver. Esta consulta
# nao recalcula nem corrige valores recebidos da API.

spark.sql(f"""
CREATE OR REPLACE TABLE {TABELA_GOLD_DEPUTADO}
USING DELTA
COMMENT 'Metricas anuais de despesas da CEAP agrupadas por deputado.'
AS
SELECT
    id_deputado,
    ano,
    COUNT(*) AS quantidade_despesas,
    SUM(valor_documento) AS total_valor_documento,
    SUM(valor_glosa) AS total_valor_glosa,
    SUM(valor_liquido) AS total_valor_liquido,
    AVG(valor_liquido) AS media_valor_liquido
FROM {TABELA_SILVER}
GROUP BY id_deputado, ano
""")

comentarios_deputado = {
    "id_deputado": "Identificador do deputado responsavel pela despesa.",
    "ano": "Ano de referencia da despesa.",
    "quantidade_despesas": "Quantidade de registros de despesas do deputado no ano.",
    "total_valor_documento": "Soma dos valores originais dos documentos de despesa.",
    "total_valor_glosa": "Soma dos valores glosados das despesas.",
    "total_valor_liquido": "Soma dos valores liquidos registrados na camada Silver.",
    "media_valor_liquido": "Media do valor liquido por registro de despesa."
}

for coluna, comentario in comentarios_deputado.items():
    spark.sql(
        f"COMMENT ON COLUMN {TABELA_GOLD_DEPUTADO}.{coluna} IS '{comentario}'"
    )

print("Tabela despesas_por_deputado criada e documentada.")

# COMMAND ----------

# 3. Reconciliacao: despesas por deputado x Silver
#
# Quantidade de registros e somas financeiras da Gold devem corresponder
# aos totais da Silver.

reconciliacao_deputado = spark.sql(f"""
SELECT
    'Silver' AS camada,
    COUNT(*) AS quantidade_despesas,
    SUM(valor_documento) AS total_valor_documento,
    SUM(valor_glosa) AS total_valor_glosa,
    SUM(valor_liquido) AS total_valor_liquido
FROM {TABELA_SILVER}

UNION ALL

SELECT
    'Gold - por deputado' AS camada,
    SUM(quantidade_despesas) AS quantidade_despesas,
    SUM(total_valor_documento) AS total_valor_documento,
    SUM(total_valor_glosa) AS total_valor_glosa,
    SUM(total_valor_liquido) AS total_valor_liquido
FROM {TABELA_GOLD_DEPUTADO}
""")

display(reconciliacao_deputado)

# COMMAND ----------

# 4. GOLD - Despesas por categoria e mes
#
# Pergunta: Quais categorias concentram os maiores gastos e como os valores
# se distribuem ao longo dos meses?
# Grao: uma linha por ano, mes e tipo_despesa.

spark.sql(f"""
CREATE OR REPLACE TABLE {TABELA_GOLD_CATEGORIA}
USING DELTA
COMMENT 'Metricas mensais de despesas da CEAP agrupadas por categoria.'
AS
SELECT
    ano,
    mes,
    tipo_despesa,
    COUNT(*) AS quantidade_despesas,
    SUM(valor_documento) AS total_valor_documento,
    SUM(valor_glosa) AS total_valor_glosa,
    SUM(valor_liquido) AS total_valor_liquido,
    AVG(valor_liquido) AS media_valor_liquido
FROM {TABELA_SILVER}
GROUP BY ano, mes, tipo_despesa
""")

comentarios_categoria = {
    "ano": "Ano de referencia das despesas.",
    "mes": "Mes de referencia das despesas, de 1 a 12.",
    "tipo_despesa": "Categoria ou tipo de despesa informado pela API.",
    "quantidade_despesas": "Quantidade de registros da categoria no mes.",
    "total_valor_documento": "Soma dos valores originais dos documentos de despesa.",
    "total_valor_glosa": "Soma dos valores glosados das despesas.",
    "total_valor_liquido": "Soma dos valores liquidos registrados na camada Silver.",
    "media_valor_liquido": "Media do valor liquido por registro de despesa."
}

for coluna, comentario in comentarios_categoria.items():
    spark.sql(
        f"COMMENT ON COLUMN {TABELA_GOLD_CATEGORIA}.{coluna} IS '{comentario}'"
    )

print("Tabela despesas_por_categoria criada e documentada.")

# COMMAND ----------

# 5. Reconciliacao: despesas por categoria x Silver
#
# A agregacao por ano, mes e tipo de despesa deve preservar a quantidade
# de registros e os totais financeiros da Silver.

reconciliacao_categoria = spark.sql(f"""
SELECT
    'Silver' AS camada,
    COUNT(*) AS quantidade_despesas,
    SUM(valor_documento) AS total_valor_documento,
    SUM(valor_glosa) AS total_valor_glosa,
    SUM(valor_liquido) AS total_valor_liquido
FROM {TABELA_SILVER}

UNION ALL

SELECT
    'Gold - por categoria' AS camada,
    SUM(quantidade_despesas) AS quantidade_despesas,
    SUM(total_valor_documento) AS total_valor_documento,
    SUM(total_valor_glosa) AS total_valor_glosa,
    SUM(total_valor_liquido) AS total_valor_liquido
FROM {TABELA_GOLD_CATEGORIA}
""")

display(reconciliacao_categoria)

# COMMAND ----------

# 6. Analise: deputados com maiores valores liquidos anuais

display(spark.sql(f"""
SELECT
    id_deputado,
    ano,
    quantidade_despesas,
    total_valor_liquido
FROM {TABELA_GOLD_DEPUTADO}
ORDER BY total_valor_liquido DESC
LIMIT 20
"""))

# COMMAND ----------

# 7. Analise: categorias com maiores valores liquidos acumulados

display(spark.sql(f"""
SELECT
    ano,
    tipo_despesa,
    SUM(quantidade_despesas) AS quantidade_despesas,
    SUM(total_valor_liquido) AS total_valor_liquido
FROM {TABELA_GOLD_CATEGORIA}
GROUP BY ano, tipo_despesa
ORDER BY total_valor_liquido DESC
LIMIT 20
"""))

# COMMAND ----------

# 8. Resumo final
#
# As tabelas sao recriadas de forma reproduzivel com CREATE OR REPLACE.
# Confira as secoes 3 e 5: quantidades e totais Gold devem coincidir com Silver.

print("Camada Gold finalizada.")
print(f"Tabela criada: {TABELA_GOLD_DEPUTADO}")
print(f"Tabela criada: {TABELA_GOLD_CATEGORIA}")