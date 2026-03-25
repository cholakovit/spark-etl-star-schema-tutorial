# Spark ETL tutorial (complex)

PySpark demo pipeline: read **CSV** sources (orders, products, customers, returns), **transform** with broadcast joins and window functions, apply **data quality** rules, then write a **partitioned Parquet star-schema mart** (fact_sales, fact_returns, dim_product, dim_customer, dim_date).

## GitHub

| Field | Suggestion |
|-------|------------|
| **Repository name** | `spark-etl-star-schema-tutorial` or `pyspark-etl-complex-demo` |
| **Description** | PySpark ETL: CSV → broadcast joins, windowing, quality checks → partitioned Parquet star schema (facts + dims). Local Spark; YAML config. |

**Short description (≤350 chars):**  
`PySpark analytics pipeline: ingest orders/products/customers/returns, transform with broadcast joins and windowing, data quality, write star-schema facts and dimensions as partitioned Parquet. Python 3.13+, PySpark 4.x, config.yaml.`

## What it does

- Reads raw CSV data (orders, products, customers, returns).
- Cleans and transforms (casts, joins, windows).
- Loads a **star-schema** mart.
- Highlights **broadcast joins**, **partitioning**, **windowing**, and **data quality** checks.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           RAW LAYER (CSV)                                    │
│  orders.csv │ products.csv │ customers.csv │ returns.csv                     │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                           INGEST (Spark read)                                │
│  Read CSVs → infer schema → DataFrame per source                             │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                           TRANSFORM                                          │
│  • Type casting (string → int, date, double)                                 │
│  • Broadcast joins (products, customers)                                     │
│  • Windowing (rank, running totals)                                          │
│  • Data quality (drop nulls, dedupe)                                         │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                           MODEL (Star Schema)                                │
│                                                                              │
│     dim_product     dim_customer     dim_date                                │
│          \               |               /                                   │
│           \              |              /                                    │
│            \             |             /                                     │
│             \            |            /                                      │
│              ▼           ▼           ▼                                       │
│              ─────────────────────────                                       │
│                    fact_sales                                                │
│              ─────────────────────────                                       │
│                    fact_returns                                              │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                           MART (Parquet, partitioned)                        │
│  data/mart/fact_sales/  fact_returns/  dim_product/  dim_customer/  dim_date/│
└─────────────────────────────────────────────────────────────────────────────┘
```

## Concepts

| Concept | Role |
|---------|------|
| **Broadcast join** | Send small tables to all executors to avoid shuffle. |
| **Partitioning** | Write fact_sales by order_date for faster date filters. |
| **Windowing** | Rank products by revenue; running totals per customer. |
| **Data quality** | Drop null keys; log dropped rows. |
| **Star schema** | Fact tables (measures) + dimension tables (attributes). |

## Data flow (logical)

```
orders ──┐
         ├──► transform_sales ──► windowing ──► quality ──► fact_sales
products ┘

returns ──┬──► transform_returns ──► quality ──► fact_returns
orders ───┘
products ┘

sales (min/max date) ──► build_dim_date ──► dim_date

sales ──► distinct product cols ──► dim_product
customers ──► cast customer_id ──► dim_customer
```

## Star schema (columns)

```
                    dim_product
                    (product_id, name, category, price)
                           │
                           │ product_id
                           ▼
dim_customer ─────────► fact_sales ◄───────── dim_date
(customer_id, name, region)  (order_id, customer_id, product_id,   (date_id, year, month, week)
        │                    quantity, amount, order_date, revenue)
        │
        └──► fact_returns ◄── (return_id, order_id, product_id, return_date, reason)
```

## Project layout

```
spark-etl-tutorial-complex/
├── config.yaml
├── main.py                 # entrypoint → runs pipeline in src/main.py
├── pyproject.toml
├── uv.lock
├── data/
│   ├── raw/                # orders, products, customers, returns (CSV)
│   └── mart/               # Parquet output (facts + dims)
└── src/
    ├── config.py           # load YAML
    ├── ingest.py
    ├── quality.py
    ├── model.py            # write mart
    ├── main.py             # orchestrates steps
    └── transform/
        ├── sales.py
        ├── returns.py
        ├── windowing.py
        └── dim_date.py
```

Sample CSVs live under `data/raw/`. There is no bundled `scripts/gen_data.py` in this repo; add your own generator if you need fresh synthetic data.

## Pipeline steps

1. **Config** — Load paths and options from `config.yaml`.
2. **Ingest** — Read all CSVs into DataFrames.
3. **Transform – sales** — Join orders with products (broadcast for small product dimension).
4. **Transform – windowing** — Revenue rank per product; running total per customer.
5. **Transform – returns** — Join returns with orders and products.
6. **Transform – dim_date** — Build date dimension from min/max order dates in sales.
7. **Data quality** — Drop rows with null keys; log counts.
8. **Model – write mart** — Write fact and dimension tables with partitioning.
9. **Orchestrator** — `src/main.py` runs the above in order (local Spark cluster config in code).

## Run

Requires **Java** for Spark. From the repository root:

```bash
uv sync
uv run python main.py
```

Alternative:

```bash
uv run python -m src.main
```

## License

Add a `LICENSE` file when publishing the repository.
