# Data Pipeline: franquias de café

Pipeline de dados de ponta a ponta que simula uma rede de cafeterias. Ela busca pedidos numa API (JSON), transforma com **PySpark** e grava num **PostgreSQL**, orquestrada pelo **Apache Airflow** e rodando em **Docker**.

- **Status (2026-12-25):** projeto de estudo. A versão no GitHub (fev/2026) usa funções soltas. Na minha máquina há uma **refatoração para classes ainda sem commit**, e esta documentação descreve essa versão. ⚠️ Ela tem erros que impedem as tasks de rodar: ver [Problemas conhecidos](#problemas-conhecidos).

## Arquitetura

```mermaid
flowchart LR
    API["API de pedidos<br/>Flask, porta 5000<br/>(pasta ../api)"] -->|1 pedido aleatório por chamada| EX[extract]
    CSV1[cafes.csv] --> TC
    CSV2[menu_items.csv] --> TM
    EX -->|orders_data.json<br/>orders_items_data.json| TO & TI
    subgraph Airflow["Airflow (DAG cafe_pipeline)"]
        EX
        TC["process_cafes"]
        TM["process_menu_items"]
        TO["process_orders"]
        TI["process_order_items"]
    end
    TC -->|overwrite| PG[("PostgreSQL<br/>postgres_project")]
    TM -->|overwrite| PG
    TO -->|append| PG
    TI -->|append| PG
```

Ordem das tasks: `extract` → (`process_cafes`, `process_menu_items`, `process_orders`) → `process_order_items`, que espera `process_orders`.

| Camada | Arquivo | O que faz |
|---|---|---|
| Extração | `src/extract.py` | chama a API e salva o pedido e os itens em `data/*.json` (sobrescreve a cada chamada) |
| Transformação | `src/transform.py` | funções puras, DataFrame entra e DataFrame sai (regras abaixo) |
| Carga | `src/load.py` | grava via JDBC: `overwrite` (com truncate) ou `append` |
| Orquestração | `dags/main_dag.py` | DAG `cafe_pipeline`, só disparo manual (`schedule=None`), 1 nova tentativa |
| Execução sem Airflow | `src/main.py` | roda as 4 etapas em sequência, para teste local |

## Fonte de dados

| Fonte | Formato | O que é |
|---|---|---|
| API (`GET /` na porta 5000) | JSON `{"order": {...}, "items": [...]}` | sorteia **um pedido** de `../api/data/sales_orders.csv` com seus itens. Pode repetir pedidos já sorteados |
| `data/cafes.csv` | CSV, 21 cafés | cadastro dos estabelecimentos (lugares, wifi, tomadas...) |
| `data/menu_items.csv` | CSV, 38 itens | cardápio com preço e custo |

⚠️ A API mora em `cafe-analises/api/`, **fora deste repositório**. Quem clonar só o repo não tem como rodar a extração.

## Modelo de destino

| Tabela | Tipo | Uma linha é... | Chave | Carga |
|---|---|---|---|---|
| `cafes_table` | dimensão | um café | `id` | overwrite: reconstruída a cada execução |
| `menu_items_table` | dimensão | um item do cardápio | `id` | overwrite |
| `orders_table` | fato | um pedido | `id` | append |
| `orders_items_table` | fato | um item de um pedido | `id` | append |

Relações: `orders.establishment_id → cafes.id` · `orders_items.order_id → orders.id` · `orders_items.menu_item_id → menu_items.id`. Nenhuma delas é garantida no banco (sem chave primária nem estrangeira).

## Regras de transformação

- **Cafés:** a coluna `seats` vira `min_seats`, `max_seats` e `avg_seats` ("50+" é lido como 50 a 50); colunas 0/1 viram booleano; espaços removidos; `establishment_type` sai de: menos de 10 lugares = *Coffee Stand / To Go*; mais de 40 com wifi e tomada = *Co-working Friendly*; mais de 40 = *Large Cafe*; o resto = *Standard Cafe*.
- **Cardápio:** `gross_margin` = preço − custo; `margin_percentage`; `price_category`: menos de 10 = *Budget*, de 10 a 20 = *Standard*, acima de 20 = *Premium*.
- **Pedidos:** de `created_at` saem `order_date`, `order_hour`, `day_of_week`, `month_name` e `day_period` (6–11 Manhã, 12–14 Almoço, 15–18 Tarde, 19 em diante Noite, 0–5 Fora do horário).
- **Itens:** `total_price` = quantidade × preço unitário.

## Rodar de novo dá o mesmo resultado?

**Nas dimensões, sim** (overwrite). **Nos fatos, não.** Cada execução acrescenta o pedido sorteado; se a API sortear um pedido que já entrou, ele fica **duplicado**, porque não há chave nem verificação. Para consultar sem duplicata:

```sql
SELECT COUNT(*) AS linhas, COUNT(DISTINCT id) AS pedidos FROM orders_table;  -- os dois deveriam ser iguais
```

Não há reprocessamento de período: a fonte não tem data de corte. Para recomeçar do zero, apague as tabelas de fato.

## Como rodar

**Pré-requisitos:** Docker e Python 3 (para a API).

```bash
# 1. Credenciais do banco do projeto
cp config/.env.example config/.env     # preencher DATABASE, DATABASE_USER, DATABASE_PASSWORD

# 2. API de pedidos (outro terminal; a pasta fica fora deste repo)
cd ../api && pip install -r requirements.txt && python main.py    # http://127.0.0.1:5000

# 3. Airflow + bancos
docker compose --env-file config/.env up --build
```

Airflow em http://localhost:8080 (usuário `admin`, senha `admin`, criados pelo `airflow-init`; só para uso local). Despausar a DAG `cafe_pipeline` e disparar à mão.

O `--env-file` é necessário porque o compose lê as variáveis do banco do `config/.env`, e não de um `.env` na raiz. Escreva o `.env` sem espaços em volta do `=`.

## Problemas conhecidos

Achados ao documentar, em 2026-12-25. Os três primeiros **impedem as tasks de rodar** na versão refatorada (a do GitHub não tem esses erros):

1. `dags/main_dag.py`, `get_spark()`: falta `.getOrCreate()`. A função devolve o *builder* do Spark, e não uma sessão, então a primeira leitura falha.
2. `src/transform.py`, `transform_cafe_table`: chama `_convert_columns_to_binary(df, columns_names)`, mas a variável se chama `cols_to_convert` (`NameError`).
3. `src/transform.py`: `_establishment_type_column(df)` não tem o parâmetro `self` e é chamado como método (`TypeError`).
4. `src/load.py`: lê `DATABAES_HOST` (erro de digitação). O `DATABASE_HOST=postgres_project` do compose é ignorado, e a conexão cai no padrão `host.docker.internal:5432`. Funciona porque a porta 5432 está publicada, mas por acaso.
5. `init.sql` cria tabelas com nomes diferentes dos que a carga usa (`cafes_tables`, `menu_items`, `cafe_id`...). Na prática, o Spark cria as próprias tabelas, e as do `init.sql` ficam vazias.
6. `src/main.py` grava o cardápio em `menu_items`, enquanto a DAG grava em `menu_items_table`.
7. Os fatos duplicam quando a API repete um pedido (ver acima).
8. A API fica fora do repositório.
