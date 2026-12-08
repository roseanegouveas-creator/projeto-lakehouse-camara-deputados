# projeto-lakehouse-camara-deputados
Projeto Lakehouse com dados abertos da Câmara dos Deputados, utilizando Databricks e arquitetura Medallion (Bronze, Silver e Gold).

## Estrutura

```
databricks.yml                      # Configuração do Databricks Asset Bundle (targets dev/prod)
resources/camara_deputados.job.yml  # Job Bronze -> Silver -> Gold (serverless)
src/01_bronze_ingestao.py           # API -> Landing -> Bronze (Auto Loader)
src/02_silver.py                    # Bronze -> Silver
src/03_gold.py                      # Silver -> Gold
```

## Deploy com Databricks Asset Bundles

Pré-requisitos: [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) v0.218+ e o host do workspace configurado em `databricks.yml`.

```bash
# Autenticação
databricks auth login --host https://<SEU-WORKSPACE>.cloud.databricks.com

# Validar, publicar e executar (target dev é o padrão)
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run camara_deputados_medallion -t dev

# Executar com parâmetros específicos
databricks bundle run camara_deputados_medallion -t dev --params ano=2024,mes=03,extrair=sim

# Produção
databricks bundle deploy -t prod
```

Os notebooks esperam que o catálogo `camara_deputados`, os schemas `bronze` e `silver` e os volumes `bronze.landing` / `bronze.checkpoints` existam no Unity Catalog.
