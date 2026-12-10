# 🏛️ Lakehouse Câmara dos Deputados — Análise de Despesas Parlamentares

> Transformando dados públicos da Câmara dos Deputados em informação organizada, auditável e pronta para análise.

![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Lakehouse-00ADD8)
![API](https://img.shields.io/badge/Fonte-C%C3%A2mara%20dos%20Deputados-2563EB)

---

## 🔎 Visão geral

Este projeto implementa um Lakehouse no **Databricks Free Edition**, utilizando a API pública de Dados Abertos da Câmara dos Deputados para coletar, armazenar, tratar e disponibilizar dados de despesas parlamentares da **Cota para o Exercício da Atividade Parlamentar (CEAP)**.

A solução segue a arquitetura medalhão:

**API → Landing → Bronze → Silver → Gold → Dashboard HTML**

O pipeline foi organizado em notebooks Python e utiliza o **Unity Catalog**, **Delta Lake**, **Auto Loader** e **Databricks Asset Bundles** para estruturar e orquestrar o processamento.

## 🎯 Objetivo e perguntas de análise

A camada analítica foi preparada para apoiar perguntas como:

1. Quais categorias concentram os maiores valores de despesas?
2. Como os valores e a quantidade de despesas se distribuem ao longo dos meses?
3. Quais deputados apresentam os maiores valores de despesas registrados?
4. Qual é a relação entre valores de documentos, glosas e valores líquidos registrados?
5. Como os indicadores variam por mês e por categoria?

## 🌐 Fonte de dados

- **Fonte:** API de Dados Abertos da Câmara dos Deputados.
- **Documentação:** https://dadosabertos.camara.leg.br/swagger/api.html
- **Endpoint-base:** `https://dadosabertos.camara.leg.br/api/v2`
- **Dados utilizados:** despesas da CEAP associadas aos deputados, com recorte por ano e mês.

A API é pública. O projeto não exige chave de autenticação para as consultas utilizadas.

---

## 🏗️ Arquitetura medalhão

```mermaid
flowchart LR
    API["API Dados Abertos\nCâmara dos Deputados"]
    --> LANDING["Landing\nArquivos JSON"]
    --> BRONZE["Bronze\nDados brutos + Auto Loader"]
    --> SILVER["Silver\nTratamento + qualidade + deduplicação"]
    --> GOLD["Gold\nAgregações analíticas"]
    --> DASH["Dashboard HTML\nIndicadores + gráficos + filtros"]
```

### Organização no Unity Catalog

Catálogo utilizado:

`camara_deputados`

Schemas:

| Camada | Finalidade |
|---|---|
| `bronze` | Armazenamento dos dados brutos ingeridos a partir dos arquivos da Landing. |
| `silver` | Dados tratados, padronizados e preparados para análise. |
| `gold` | Tabelas agregadas para responder às perguntas de negócio. |

### Tabelas Gold

O notebook `03_gold.py` gera duas tabelas analíticas:

| Tabela | Granularidade / conteúdo |
|---|---|
| `camara_deputados.gold.despesas_por_deputado` | Consolidação anual das despesas por ID de deputado, incluindo quantidade, valores de documentos, glosas, valores líquidos e média. |
| `camara_deputados.gold.despesas_por_categoria` | Consolidação por ano, mês e tipo de despesa, incluindo quantidade, valores de documentos, glosas, valores líquidos e média. |

As tabelas Gold são recriadas de forma reprodutível com `CREATE OR REPLACE TABLE`. Portanto, uma nova execução substitui o conteúdo das tabelas existentes a partir dos dados disponíveis na Silver, sem criar uma tabela nova a cada execução.

---

## 📊 Dashboard executiva

Foi desenvolvido um relatório em **HTML**, inspirado no padrão visual do projeto de referência aprovado. A dashboard utiliza os dados exportados das duas tabelas Gold:

- `despesas_por_deputado`
- `despesas_por_categoria`

Arquivo:

[`dashboard/dashboard_camara_deputados_gold.html`](dashboard/dashboard_camara_deputados_gold.html)

A dashboard apresenta:

- Indicadores gerais de quantidade de despesas, valores de documentos, glosas e valores líquidos;
- Quantidade de deputados e categorias;
- Distribuição dos valores por categoria;
- Comparação entre documentos, glosas e valores líquidos;
- Evolução mensal;
- Ranking dos deputados por valor de documentos;
- Tabelas detalhadas por categoria e por deputado;
- Filtros por mês, categoria e ID do deputado.

### Como visualizar

Baixe o arquivo HTML do repositório e abra-o em um navegador atualizado. A biblioteca Chart.js é carregada por CDN, portanto é necessária conexão com a internet para renderizar os gráficos.

**Importante:** o HTML é uma fotografia dos dados exportados no momento em que foi gerado. Ele não consulta o Databricks em tempo real. Quando as tabelas Gold forem atualizadas, será necessário exportar novamente os dados e atualizar o HTML para refletir a nova carga.

---

## 📁 Estrutura do repositório

```text
projeto-lakehouse-camara-deputados/
├── dashboard/
│   └── dashboard_camara_deputados_gold.html
├── resources/
│   └── camara-deputados-job.yml
├── src/
│   ├── 01_bronze_ingestao.py
│   ├── 02_silver.py
│   └── 03_gold.py
├── databricks.yml
└── README.md
```

---

## 🚀 Como reproduzir o projeto

O projeto pode ser clonado e implantado em outro workspace Databricks. Cada pessoa deve autenticar a própria conta; o endereço do workspace não deve ser fixado no arquivo `databricks.yml`.

### 1. Pré-requisitos

- Conta no Databricks Free Edition;
- Git instalado;
- Databricks CLI instalado.

Instalação da CLI no Windows:

```powershell
winget install Databricks.DatabricksCLI
```

Verifique a instalação:

```bash
databricks -v
```

### 2. Clonar o repositório

```bash
git clone https://github.com/roseanegouveas-creator/projeto-lakehouse-camara-deputados.git
cd projeto-lakehouse-camara-deputados
```

### 3. Autenticar no próprio workspace

Execute o login apontando para o workspace Databricks que será utilizado:

```bash
databricks auth login --host https://<URL-DO-SEU-WORKSPACE> --profile meu-perfil
```

Valide a autenticação:

```bash
databricks current-user me -p meu-perfil
```

> Cada usuário deve utilizar seu próprio workspace e perfil de autenticação. Não é necessário alterar o repositório para inserir URL, token ou credenciais pessoais.

### 4. Validar o Asset Bundle

Na raiz do repositório:

```bash
databricks bundle validate -t dev -p meu-perfil
```

A validação deve finalizar com `Validation OK!`.

### 5. Implantar o projeto

```bash
databricks bundle deploy -t dev -p meu-perfil
```

O deploy publica os arquivos do projeto no workspace autenticado e disponibiliza os recursos definidos no Asset Bundle.

---

## ▶️ Execução e parâmetros

O notebook Bronze possui os parâmetros:

| Parâmetro | Descrição | Exemplo |
|---|---|---|
| `ano` | Ano de referência da consulta. | `2025` |
| `mes` | Mês a consultar ou todos os meses. | `01` ou `todos` |
| `extrair` | Define se a API será consultada novamente. | `sim` ou `nao` |

### ⚠️ Recomendação para a primeira execução: utilizar apenas um mês

Para facilitar a avaliação e evitar uma execução longa no Databricks Free Edition, recomenda-se que o professor faça primeiro um teste com **apenas um mês**, por exemplo:

```text
ano = 2025
mes = 01
extrair = sim
```

A consulta de `mes=todos` percorre os 12 meses do ano e pode levar mais tempo, pois envolve a consulta aos deputados e às respectivas despesas mensais. Para validar o funcionamento inicial, o recorte de um mês reduz o volume de chamadas e o tempo de processamento.

Depois que a execução de um mês for concluída com sucesso, o professor poderá executar os demais meses ou utilizar `mes=todos` para ampliar a carga.

O parâmetro `extrair` permite controlar a etapa de consulta à API:
- `sim`: consulta a API e verifica se há conteúdo novo para gravar na Landing;
- `nao`: não realiza nova extração da API e processa os arquivos que já estão disponíveis na Landing.

### Ordem de execução

Execute os notebooks na sequência:

1. `src/01_bronze_ingestao.py` — consulta a API, grava os arquivos na Landing e ingere os dados na Bronze por Auto Loader.
2. `src/02_silver.py` — trata, padroniza, aplica regras de qualidade e realiza a carga incremental na Silver.
3. `src/03_gold.py` — gera as duas tabelas analíticas Gold e executa as conferências previstas no notebook.

Os notebooks também estão definidos no Job do Asset Bundle, com dependências entre as etapas.

---

## 🔁 Estratégia incremental

A Landing mantém os arquivos JSON utilizados na ingestão. O Auto Loader utiliza checkpoint persistente para controlar os arquivos já processados e identificar novos arquivos disponíveis.

A proposta é que novas execuções processem arquivos novos sem precisar reingerir todos os arquivos antigos. A camada Silver utiliza processamento incremental e `MERGE` para inserir ou atualizar os registros tratados.

A camada Gold utiliza `CREATE OR REPLACE TABLE` para recalcular as agregações com base no conteúdo disponível na Silver. Assim, a execução da Gold não acumula os mesmos totais por meio de inserções repetidas.

Para demonstrar o comportamento incremental durante a avaliação, recomenda-se:

1. Executar a Bronze com `extrair=sim` para um mês;
2. Executar novamente sem adicionar novos arquivos e observar que o Auto Loader não deve reprocessar arquivos já reconhecidos pelo checkpoint;
3. Adicionar ou disponibilizar um novo arquivo na Landing e executar a Bronze novamente;
4. Executar Silver e Gold para refletir os novos dados nas camadas analíticas.

---

## 🧪 Validações e observações sobre os dados

Durante a execução, conferir:

- Se os arquivos JSON foram gravados na Landing;
- Se a Bronze ingeriu os arquivos esperados;
- Se a Silver concluiu as transformações e verificações de qualidade;
- Se as duas tabelas Gold foram criadas;
- Se as conferências de quantidade e valores entre Silver e Gold foram concluídas.

**Observação analítica:** na carga utilizada para gerar a dashboard foram identificados valores negativos em `total_valor_liquido` em parte dos agrupamentos. Esses valores foram mantidos como estavam nas tabelas Gold, sem correção na camada de apresentação. A regra de cálculo deve ser revisada antes de interpretar esses valores como resultado financeiro definitivo.

---

## 🛠️ Tecnologias utilizadas

- **Databricks Free Edition:** ambiente de desenvolvimento e processamento;
- **Python:** extração, transformação e tratamento;
- **API REST:** fonte pública dos dados;
- **Unity Catalog:** organização e governança dos dados;
- **Delta Lake:** armazenamento das tabelas;
- **Auto Loader:** ingestão incremental dos arquivos da Landing;
- **Databricks Asset Bundles:** configuração e implantação dos recursos;
- **SQL:** consultas e agregações analíticas;
- **HTML, CSS e JavaScript:** dashboard executiva;
- **Chart.js:** visualizações gráficas.

---

## 👩‍💻 Projeto

**Projeto:** Lakehouse Câmara dos Deputados  
**Tema:** Engenharia de Dados — API, arquitetura medalhão, Databricks e Delta Lake  
**Repositório:** https://github.com/roseanegouveas-creator/projeto-lakehouse-camara-deputados
