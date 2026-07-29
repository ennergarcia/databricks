# Databricks na prática — da plataforma à governança

> Anotações de estudo sobre a Databricks Intelligence Platform, cobrindo desde os fundamentos do Delta Lake até governança com Unity Catalog, com exemplos hands-on em SQL e PySpark ao longo de um pipeline de transações de cartão de crédito.

## Índice

1. [Databricks Intelligence Platform](#1-databricks-intelligence-platform)
2. [Ingestão e carga de dados](#2-ingestão-e-carga-de-dados)
3. [Transformação de dados](#3-transformação-de-dados)
4. [Processamento incremental de dados](#4-processamento-incremental-de-dados)
5. [Produtização de pipelines de dados](#5-produtização-de-pipelines-de-dados)
6. [Governança e qualidade de dados](#6-governança-e-qualidade-de-dados)

---

## 1. Databricks Intelligence Platform

A Databricks reúne, em uma única plataforma, o armazenamento (Delta Lake), o processamento (clusters Spark serverless ou dedicados), consumo analítico (Databricks SQL), machine learning e governança (Unity Catalog) — o conceito de **lakehouse**: a flexibilidade de um data lake com as garantias transacionais de um data warehouse.

![Visão geral da plataforma](assets/diagrama-1-plataforma.svg)

### Delta Lake

Delta Lake é o formato de armazenamento open-source por trás de toda tabela na Databricks: arquivos Parquet acompanhados de um **transaction log** (`_delta_log`) que registra cada operação de escrita. É esse log que garante propriedades ACID, time travel e leitura consistente mesmo com escritas concorrentes.

![Anatomia de uma tabela Delta](assets/diagrama-2-delta-lake.svg)

**Hands-on — entendendo tabelas Delta:**

```sql
CREATE TABLE risco_credito.bronze.transacoes (
  transacao_id STRING,
  cliente_id STRING,
  valor DOUBLE,
  data_transacao TIMESTAMP
) USING DELTA;

INSERT INTO risco_credito.bronze.transacoes VALUES
  ('t1', 'c001', 250.00, current_timestamp());

-- o log de transações permite consultar versões anteriores
DESCRIBE HISTORY risco_credito.bronze.transacoes;

SELECT * FROM risco_credito.bronze.transacoes VERSION AS OF 0;
SELECT * FROM risco_credito.bronze.transacoes TIMESTAMP AS OF '2026-07-01';
```

### Recursos avançados do Delta Lake

- **Schema enforcement** — rejeita automaticamente escritas com schema incompatível.
- **Schema evolution** — permite adicionar colunas de forma controlada com `mergeSchema`.
- **Time travel** — consulta qualquer versão anterior da tabela, útil para auditoria e rollback.
- **MERGE INTO** — upsert nativo, essencial para cargas incrementais.
- **Constraints** — `CHECK` e `NOT NULL` aplicados na escrita.

**Hands-on — aplicando recursos avançados:**

```sql
-- schema evolution controlada
ALTER TABLE risco_credito.bronze.transacoes ADD COLUMN canal STRING;

-- constraint de qualidade
ALTER TABLE risco_credito.bronze.transacoes
  ADD CONSTRAINT valor_positivo CHECK (valor > 0);

-- upsert incremental
MERGE INTO risco_credito.silver.transacoes AS destino
USING atualizacoes AS origem
ON destino.transacao_id = origem.transacao_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

### Otimizando o layout dos arquivos

Muitos arquivos pequenos prejudicam performance de leitura. O Databricks resolve isso com `OPTIMIZE` (compactação) e `ZORDER` (co-localização de dados relacionados, acelerando filtros):

```sql
OPTIMIZE risco_credito.silver.transacoes
  ZORDER BY (cliente_id);

-- remove arquivos órfãos antigos (fora da janela de retenção)
VACUUM risco_credito.silver.transacoes RETAIN 168 HOURS;
```

### Entidades relacionais: bancos, tabelas e views

**Hands-on — configurando tabelas e views:**

```sql
CREATE DATABASE IF NOT EXISTS risco_credito.silver;

-- tabela gerenciada: Databricks controla dados + metadados
CREATE TABLE risco_credito.silver.transacoes_limpas
USING DELTA
AS SELECT * FROM risco_credito.bronze.transacoes WHERE valor > 0;

-- view: não armazena dados, só a definição da query
CREATE VIEW risco_credito.gold.resumo_diario AS
SELECT cliente_id, sum(valor) AS total_dia, count(*) AS qtd_transacoes
FROM risco_credito.silver.transacoes_limpas
GROUP BY cliente_id;
```

Tabelas **gerenciadas** têm seus dados apagados junto com a tabela; tabelas **externas** (`LOCATION '...'`) apontam para um caminho de storage que sobrevive mesmo se a tabela for removida do catálogo.

---

## 2. Ingestão e carga de dados

### LakeFlow e LakeFlow Connect

**LakeFlow** é a camada de engenharia de dados da Databricks (ingestão + transformação + orquestração). Dentro dela, o **LakeFlow Connect** oferece conectores prontos para trazer dados de fontes externas sem escrever conectores customizados do zero.

![Ingestão com LakeFlow Connect](assets/diagrama-3-lakeflow-connect.svg)

- **Conectores gerenciados (managed)** — para SaaS (Salesforce, Workday) e bancos via CDC (SQL Server, PostgreSQL), com ingestão incremental automática.
- **Conectores padrão (standard)** — para fontes como filas de mensagens e serviços de arquivos, configurados manualmente.
- **Upload de arquivo** — para cargas pontuais direto pela interface, útil em prototipagem.

**Hands-on — ingerindo dados corporativos:**

```python
# Ingestão de uma tabela via conector gerenciado (CDC)
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

w.pipelines.create(
    name="ingestao_transacoes_cdc",
    catalog="risco_credito",
    target="bronze",
    ingestion_definition={
        "connection_name": "conexao_sqlserver_producao",
        "objects": [
            {"table": {"source_schema": "dbo", "source_table": "transacoes"}}
        ]
    }
)
```

Para upload manual, o próprio SQL cria uma tabela a partir de um arquivo já colocado no volume:

```sql
CREATE TABLE risco_credito.bronze.transacoes_upload
USING CSV
OPTIONS (header = 'true', inferSchema = 'true')
LOCATION '/Volumes/risco_credito/bronze/uploads/transacoes.csv';
```

---

## 3. Transformação de dados

### Consultando arquivos diretamente

Antes mesmo de criar uma tabela, dá para consultar arquivos direto do storage — útil para explorar dados brutos:

```sql
SELECT * FROM read_files(
  '/Volumes/risco_credito/bronze/uploads/',
  format => 'csv',
  header => true
);
```

> **Lembrete técnico:** `read_files` infere schema automaticamente, mas em produção é melhor declarar o schema explicitamente — inferência automática pode mudar entre execuções se os arquivos de origem variarem.

**Hands-on — forma simplificada de consultar arquivos:**

```sql
-- sintaxe simplificada, direto do caminho
SELECT * FROM csv.`/Volumes/risco_credito/bronze/uploads/transacoes.csv`;
SELECT * FROM json.`/Volumes/risco_credito/bronze/eventos/`;
SELECT * FROM parquet.`/Volumes/risco_credito/silver/transacoes/`;
```

### A coluna `_metadata`

Toda leitura de arquivo expõe uma coluna especial `_metadata`, com informações como nome do arquivo de origem e timestamp de modificação — extremamente útil para rastreabilidade:

```sql
SELECT
  transacao_id,
  valor,
  _metadata.file_name AS arquivo_origem,
  _metadata.file_modification_time AS modificado_em
FROM json.`/Volumes/risco_credito/bronze/eventos/`;
```

### Escrevendo em tabelas

**Hands-on:**

```sql
-- CTAS: cria e popula em um só comando
CREATE TABLE risco_credito.silver.transacoes_validas
AS SELECT * FROM risco_credito.bronze.transacoes WHERE valor IS NOT NULL;

-- INSERT INTO para cargas incrementais simples
INSERT INTO risco_credito.silver.transacoes_validas
SELECT * FROM risco_credito.bronze.transacoes_novas WHERE valor IS NOT NULL;

-- overwrite completo, preservando o schema
INSERT OVERWRITE risco_credito.gold.resumo_mensal
SELECT cliente_id, sum(valor) AS total_mes
FROM risco_credito.silver.transacoes_validas
GROUP BY cliente_id;
```

### Transformações avançadas

**Hands-on:**

```sql
-- sintaxe legada de consulta JSON (ainda comum em bases mais antigas)
SELECT get_json_object(payload, '$.cliente.id') AS cliente_id
FROM risco_credito.bronze.eventos_raw;

-- join null-safe: trata NULL = NULL como verdadeiro (join padrão não trata)
SELECT a.transacao_id, b.status
FROM risco_credito.silver.transacoes a
LEFT JOIN risco_credito.silver.status_manual b
  ON a.codigo_autorizacao <=> b.codigo_autorizacao;

-- higher order function: aplica lógica a cada elemento de um array sem explodir a linha
SELECT
  transacao_id,
  transform(itens, x -> x.valor * 1.1) AS itens_com_taxa
FROM risco_credito.silver.pedidos;

-- SQL UDF reutilizável
CREATE FUNCTION risco_credito.silver.classificar_risco(score DOUBLE)
RETURNS STRING
RETURN CASE
  WHEN score >= 80 THEN 'alto'
  WHEN score >= 40 THEN 'medio'
  ELSE 'baixo'
END;

SELECT cliente_id, risco_credito.silver.classificar_risco(score) AS classificacao
FROM risco_credito.gold.scores_clientes;
```

---

## 4. Processamento incremental de dados

### Structured Streaming

Structured Streaming trata um fluxo contínuo de dados como uma tabela que cresce indefinidamente — o mesmo código de batch, com `readStream`/`writeStream`, processa dados em tempo real ou em micro-lotes agendados.

![Multi-hop com Structured Streaming e Auto Loader](assets/diagrama-4-multihop.svg)

**Hands-on:**

```python
df_stream = (spark.readStream
    .table("risco_credito.bronze.transacoes")
)

(df_stream.writeStream
    .option("checkpointLocation", "/Volumes/risco_credito/checkpoints/silver_transacoes")
    .trigger(availableNow=True)   # processa o que existe e para — bom pra jobs agendados
    .table("risco_credito.silver.transacoes")
)
```

### Ingestão incremental com Auto Loader

**Auto Loader** (`cloudFiles`) monitora um diretório no storage e processa apenas arquivos novos, mantendo o estado em checkpoints — sem precisar listar o diretório inteiro a cada execução.

**Hands-on:**

```python
df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/risco_credito/schemas/eventos")
    .load("/Volumes/risco_credito/landing/eventos/")
)

(df.writeStream
    .option("checkpointLocation", "/Volumes/risco_credito/checkpoints/bronze_eventos")
    .trigger(availableNow=True)
    .table("risco_credito.bronze.eventos")
)
```

**Opções comuns do Auto Loader:**

| Opção | Para que serve |
|---|---|
| `cloudFiles.format` | formato dos arquivos de origem (json, csv, parquet) |
| `cloudFiles.schemaLocation` | onde salvar o schema inferido/evoluído |
| `cloudFiles.inferColumnTypes` | infere tipos em vez de tratar tudo como string |
| `cloudFiles.maxFilesPerTrigger` | limita quantos arquivos processar por lote |
| `cloudFiles.schemaEvolutionMode` | como reagir a colunas novas (`addNewColumns`, `rescue`, `failOnNewColumns`) |

### Arquitetura multi-hop

O padrão **bronze → silver → gold** organiza o pipeline em camadas de refinamento crescente: bronze preserva o dado bruto (auditoria), silver aplica limpeza e regras de negócio, gold entrega agregados prontos para consumo.

**Hands-on — encadeando os hops:**

```python
# Bronze: ingestão bruta via Auto Loader (célula anterior)

# Silver: limpeza e deduplicação
(spark.readStream.table("risco_credito.bronze.eventos")
    .dropDuplicates(["evento_id"])
    .filter("valor IS NOT NULL")
    .writeStream
    .option("checkpointLocation", "/Volumes/risco_credito/checkpoints/silver_eventos")
    .trigger(availableNow=True)
    .table("risco_credito.silver.eventos")
)

# Gold: agregação de negócio
(spark.readStream.table("risco_credito.silver.eventos")
    .groupBy("cliente_id")
    .agg({"valor": "sum"})
    .writeStream
    .option("checkpointLocation", "/Volumes/risco_credito/checkpoints/gold_resumo")
    .outputMode("complete")
    .trigger(availableNow=True)
    .table("risco_credito.gold.resumo_clientes")
)
```

---

## 5. Produtização de pipelines de dados

### LakeFlow Declarative Pipelines

Em vez de orquestrar manualmente cada `readStream`/`writeStream`, o **LakeFlow Declarative Pipelines** (antigo Delta Live Tables) permite declarar o *resultado* desejado — o motor resolve dependências, paralelismo e retries automaticamente.

**Hands-on:**

```python
import dlt
from pyspark.sql.functions import col

@dlt.table(comment="Dados brutos de transações")
def bronze_transacoes():
    return (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .load("/Volumes/risco_credito/landing/transacoes/")
    )

@dlt.table(comment="Transações validadas")
@dlt.expect_or_drop("valor_positivo", "valor > 0")
def silver_transacoes():
    return dlt.read_stream("bronze_transacoes").filter(col("valor").isNotNull())

@dlt.table(comment="Resumo diário por cliente")
def gold_resumo_diario():
    return (dlt.read("silver_transacoes")
        .groupBy("cliente_id")
        .sum("valor")
    )
```

O decorator `@dlt.expect_or_drop` já embute **qualidade de dados declarativa**: registros que violam a regra são descartados e contabilizados nas métricas do pipeline, sem código de validação manual.

### LakeFlow Jobs

Jobs orquestram tarefas — notebooks, pipelines declarativos, scripts Python, SQL — com dependências entre elas, agendamento e alertas em caso de falha. É o equivalente, dentro da Databricks, a um orquestrador de workflow.

### Databricks Asset Bundles (DABs)

DABs empacotam jobs, pipelines e configurações em arquivos YAML versionáveis, permitindo o mesmo fluxo de CI/CD usado para código de aplicação.

![Deploy com Databricks Asset Bundles](assets/diagrama-5-dabs.svg)

```yaml
# databricks.yml
bundle:
  name: pipeline-risco-credito

resources:
  jobs:
    pipeline_diario:
      name: pipeline_diario_risco_credito
      tasks:
        - task_key: ingestao
          notebook_task:
            notebook_path: ./notebooks/ingestao.py
        - task_key: transformacao
          depends_on:
            - task_key: ingestao
          notebook_task:
            notebook_path: ./notebooks/transformacao.py

targets:
  dev:
    workspace:
      host: https://adb-dev.azuredatabricks.net
  prod:
    workspace:
      host: https://adb-prod.azuredatabricks.net
    mode: production
```

**Renomeando recursos entre ambientes:** por padrão, o DAB prefixa recursos com o nome do target e do usuário no `dev` (evita colisão entre desenvolvedores), e usa o nome literal em `prod` — configurável via `mode: production` no target.

**Hands-on — deployando jobs com DABs:**

```bash
databricks bundle validate
databricks bundle deploy --target dev
databricks bundle run pipeline_diario --target dev

# depois de validado, promove pra produção
databricks bundle deploy --target prod
```

**Configurações avançadas de DABs:**

```yaml
targets:
  prod:
    mode: production
    variables:
      cluster_size: "Large"
    run_as:
      service_principal_name: "sp-pipeline-prod"
```

**Comandos importantes:**

| Comando | Para que serve |
|---|---|
| `databricks bundle validate` | valida a sintaxe do YAML antes de qualquer deploy |
| `databricks bundle deploy` | sobe os recursos definidos para o workspace do target |
| `databricks bundle run <job>` | dispara a execução de um job específico |
| `databricks bundle destroy` | remove os recursos criados pelo bundle |

---

## 6. Governança e qualidade de dados

### Databricks SQL

Databricks SQL é a experiência de data warehouse dentro da plataforma: SQL editor, dashboards e warehouses serverless dedicados a consultas analíticas — sem competir por recursos com cargas de engenharia de dados.

### Privilégios sobre objetos de dados e gerenciamento de permissões

```sql
-- concede leitura a um grupo
GRANT SELECT ON TABLE risco_credito.gold.resumo_diario TO `analistas`;

-- concede uso do schema (pré-requisito pra qualquer permissão em tabela dentro dele)
GRANT USE SCHEMA ON SCHEMA risco_credito.gold TO `analistas`;

-- revoga acesso
REVOKE SELECT ON TABLE risco_credito.bronze.transacoes FROM `analistas`;

-- lista quem tem acesso a quê
SHOW GRANTS ON TABLE risco_credito.gold.resumo_diario;
```

### Unity Catalog

Unity Catalog é a camada de **governança unificada** da Databricks: um metastore central organiza dados em `catalog.schema.tabela`, com controle de acesso, linhagem automática e auditoria — válido para tabelas, volumes (arquivos), modelos de ML e funções.

![Hierarquia do Unity Catalog](assets/diagrama-6-unity-catalog.svg)

### Tópicos avançados do Unity Catalog

- **Linhagem automática** — rastreia de onde cada tabela/coluna vem, sem instrumentação manual.
- **Volumes** — governança sobre arquivos não tabulares (imagens, PDFs) dentro do mesmo modelo de permissões.
- **Delta Sharing** — compartilha tabelas com outra organização sem duplicar dados.
- **System tables** — tabelas do próprio Unity Catalog com histórico de auditoria, uso de billing e acessos.

### Controle de acesso granular (fine-grained)

Além de `GRANT`/`REVOKE` em nível de tabela, o Unity Catalog permite restringir **linhas e colunas específicas**:

```sql
-- mascara uma coluna sensível pra quem não é do grupo de risco
CREATE VIEW risco_credito.gold.clientes_mascarado AS
SELECT
  cliente_id,
  CASE
    WHEN is_account_group_member('time_risco') THEN documento
    ELSE '***MASCARADO***'
  END AS documento
FROM risco_credito.gold.clientes;

-- row-level security: cada analista só vê a própria regional
CREATE VIEW risco_credito.gold.transacoes_por_regiao AS
SELECT * FROM risco_credito.silver.transacoes
WHERE regiao = current_user_regiao();
```

### Boas práticas de cluster

- Prefira **clusters serverless** ou com **auto-termination** curto para cargas esporádicas — evita pagar por capacidade ociosa.
- Use **cluster policies** para padronizar tipo de instância, tags de custo e limites de escalonamento entre equipes.
- Separe clusters de **engenharia de dados** (jobs agendados, maior capacidade) dos de **exploração ad-hoc** (menor, com auto-shutdown agressivo).
- Habilite **Photon** em cargas SQL-intensivas — acelera consultas sem mudar o código.
- Monitore o **Spark UI** e as **system tables de billing** para identificar clusters superdimensionados.

---

## Estrutura sugerida do repositório

```
projeto/
├── README.md
├── assets/
│   └── diagramas.svg
├── notebooks/
│   ├── ingestao.py
│   ├── transformacao.py
│   └── pipeline_declarativo.py
├── databricks.yml
└── tests/
```

## Referências

- [Databricks — documentação oficial](https://docs.databricks.com/)
- [Delta Lake — documentação](https://docs.delta.io/)
- [Databricks Asset Bundles — documentação](https://docs.databricks.com/en/dev-tools/bundles/index.html)

---

*Anotações de estudo produzidas para portfólio pessoal de projetos de dados na Databricks, com exemplos e diagramas autorais.*
