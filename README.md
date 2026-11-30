# Walmart Data Engineering Pipeline

A retail data engineering project using **Neon PostgreSQL** as the source of truth, **Databricks** as the lakehouse, **dbt** for transformations, **Apache Airflow** for orchestration, and **Docker Compose** for the local execution environment.

## 1. Problem Statement

Retail data is distributed across customers, stores, products, employees, orders, and order items. These operational tables require consistent ingestion, transformation, validation, and historical tracking before they can support reliable analysis.

This project builds a pipeline that moves retail data from PostgreSQL into a layered Databricks architecture. It separates source data, technical transformations, business joins, and analytical outputs while coordinating execution through Airflow.

## 2. Features

- Six related retail source tables in Neon PostgreSQL.
- Databricks ingestion into the Bronze layer.
- Six incremental dbt models in the technical Silver layer.
- A business Silver One Big Table combining the retail entities.
- Five Gold ephemeral models used in downstream transformations.
- Five Slowly Changing Dimension Type 2 snapshots.
- A persisted `fact_orders` model.
- dbt tests for selected primary keys and business join keys.
- Airflow orchestration of ingestion, transformations, tests, and snapshots.
- **Docker containers for the Airflow platform and supporting services.**
- **Docker Compose for building, configuring, and starting the local environment.**
- An additional Amazon S3 reviews streaming route documented in the architecture.

## 3. Cloud Deployment

| Component | Responsibility |
|---|---|
| Neon PostgreSQL | Cloud source database containing the retail tables |
| Databricks | Bronze ingestion, SQL execution, and lakehouse storage |
| Databricks Unity Catalog | Organizes the `wallmart` catalog and its data layers |
| Amazon S3 | Reviews input shown in the streaming architecture |

The inspected orchestration environment runs locally through Docker Compose. The S3 reviews connector configuration and ingestion implementation are not included in the inspected source files.

## 4. System Architecture

The system separates source storage, ingestion, transformation, orchestration, and analytical storage responsibilities.

<img width="1178" height="695" alt="image" src="https://github.com/user-attachments/assets/e982a957-9acb-4f8f-a5d0-b8ef60258723" />


### Data Flow

```text
Retail CSV Files
      ↓
Neon PostgreSQL — raw schema
      ↓
Databricks — Bronze
      ↓
dbt — Silver Technical
      ↓
dbt — Silver Business / One Big Table
      ↓
Gold — Ephemeral Models, SCD Type 2 Dimensions, Order Facts

Amazon S3 Reviews → Databricks Streaming Input

Airflow → Coordinates ingestion, transformations, tests, and snapshots
```

### Docker and Orchestration

```text
Docker Compose
├── Airflow API Server
├── Airflow Scheduler
├── Airflow DAG Processor
├── Airflow Celery Worker
├── Airflow Triggerer
├── Redis — Celery task broker
└── PostgreSQL — Airflow metadata
```

Docker provides the container runtime. A custom Airflow image packages project dependencies, while Docker Compose configures and starts the services.

Airflow coordinates Databricks ingestion and dbt processing. The PostgreSQL database inside Docker stores Airflow metadata separately from the Neon retail source database.

### Component Responsibilities

| Component | Responsibility |
|---|---|
| Neon PostgreSQL | Maintains the relational source of truth |
| Databricks ingestion job | Copies source data into Bronze |
| Bronze | Stores ingested source entities |
| `silver_t` | Applies incremental transformations to individual entities |
| `silver_b.obt_b` | Combines the entities into a business table |
| Gold ephemeral models | Define reusable SQL projections for downstream processing |
| Gold snapshots | Preserve dimension history |
| `fact_orders` | Stores order-related identifiers and measures |
| Airflow | Controls task execution and dependencies |
| Redis | Brokers Celery tasks |
| Airflow PostgreSQL | Stores orchestration metadata separately from the retail database |
| Docker | Runs services in containers |
| Docker Compose | Defines the local service environment |

Ephemeral models are compiled into dependent SQL rather than created as standalone database tables. [dbt materializations documentation](https://docs.getdbt.com/docs/build/materializations)

## 5. Technology Stack

| Area | Technology |
|---|---|
| Programming | Python 3.11+ |
| Source database | Neon PostgreSQL |
| Lakehouse | Databricks and Delta tables |
| Catalog | Databricks Unity Catalog |
| Transformation | dbt Core and dbt-databricks |
| Transformation languages | SQL, Jinja, YAML |
| Orchestration | Apache Airflow |
| Job integration | Databricks SDK for Python |
| Container runtime | Docker |
| Service configuration | Docker Compose |
| Task execution | Celery |
| Task broker | Redis |
| Orchestration metadata | PostgreSQL |
| Streaming input | Amazon S3 reviews |
| Dependency management | uv |
| Development tools | Git and Visual Studio Code |

## 6. Repository Structure

The current implementation is distributed across two local workspaces:

```text
Project Data Setup/
├── walmart_dataset/
│   ├── data/
│   │   ├── customers.csv
│   │   ├── stores.csv
│   │   ├── products.csv
│   │   ├── employees.csv
│   │   ├── orders.csv
│   │   └── order_items.csv
│   ├── ddl/
│   │   └── walmart_schema.sql
│   └── load_data.py
├── src/
│   └── project_data_setup/
├── output/
│   ├── architecture/
│   ├── presentation/
│   └── customer_average_order_size.csv
├── .env.example
├── .gitignore
├── pyproject.toml
└── uv.lock

Data_Project_dbt/
├── airflow/
│   ├── dags/
│   │   └── orchestrate.py
│   ├── docker-compose.yaml
│   └── wallmart_data_engineering/
│       ├── dbt_project.yml
│       ├── models/
│       │   ├── source/
│       │   ├── silver_t/
│       │   ├── silver_b/
│       │   └── gold/
│       ├── snapshots/
│       ├── tests/
│       └── macros/
└── pyproject.toml
```

## 7. API Documentation

## 8. Local Setup

### Frontend

### Backend and Data Pipeline

**Prerequisites**

- Python 3.11+
- uv
- PostgreSQL client tools, including `psql`
- Docker Desktop with Docker Compose
- Access to the Neon database
- Access to the Databricks workspace, SQL warehouse, and ingestion job

**Source database setup**

From the data setup workspace:

```powershell
uv sync
Copy-Item .env.example .env
```

Populate the local configuration with the appropriate Neon connection strings. Scripts must explicitly load `.env`, or the variables must be exported into the terminal environment.

For a new, empty development database, connect using the direct URL:

```powershell
psql "$env:DATABASE_URL_UNPOOLED" -v ON_ERROR_STOP=1
```

Create the source schema and apply the DDL:

```sql
CREATE SCHEMA IF NOT EXISTS raw;
SET search_path TO raw, public;

\i walmart_dataset/ddl/walmart_schema.sql
```

Load the six CSV files using PostgreSQL client-side `\copy`:

```sql
\copy raw.customers FROM 'walmart_dataset/data/customers.csv' CSV HEADER
\copy raw.stores FROM 'walmart_dataset/data/stores.csv' CSV HEADER
\copy raw.products FROM 'walmart_dataset/data/products.csv' CSV HEADER
\copy raw.employees FROM 'walmart_dataset/data/employees.csv' CSV HEADER
\copy raw.orders FROM 'walmart_dataset/data/orders.csv' CSV HEADER
\copy raw.order_items FROM 'walmart_dataset/data/order_items.csv' CSV HEADER
```

The existing Python loader is unfinished; the verified historical imports used `psql \copy`.

**dbt setup**

Install dependencies from the `Data_Project_dbt` workspace:

```powershell
uv sync
```

Configure a local Databricks profile named `wallmart_data_engineering` with the workspace host, SQL warehouse HTTP path, credentials, catalog, and schema.

From `airflow/wallmart_data_engineering`, run:

```powershell
uv run dbt debug --profiles-dir .

uv run dbt run --select silver_t --profiles-dir .
uv run dbt test --select silver_t --profiles-dir .

uv run dbt run --select silver_b --profiles-dir .
uv run dbt test --select silver_b --profiles-dir .

uv run dbt snapshot --profiles-dir .
uv run dbt run --select fact_orders --profiles-dir .
```

These commands depend on Bronze tables already being available through the configured Databricks ingestion job.

**Docker environment**

Start Docker Desktop, configure the local Airflow environment and dbt profile, then run from the `airflow` directory:

```powershell
docker compose build
docker compose up airflow-init
docker compose up -d
docker compose ps
```

Open the Airflow interface at [localhost:8080](http://localhost:8080).

## 9. Environment Variables and Security

| Variable | Purpose |
|---|---|
| `DATABASE_URL` | Pooled Neon connection for application queries |
| `DATABASE_URL_UNPOOLED` | Direct Neon connection for schema operations and bulk loading |

Keep SSL enabled. Neon documents pooled connections for suitable application workloads and direct connections for operations requiring session state. [Neon connection documentation](https://github.com/neondatabase/website/blob/main/content/docs/connect/connection-pooling.md)

Security requirements:

- Keep `.env`, actual dbt profiles, and credentials outside version control.
- Publish placeholder configuration examples.
- Replace the existing hardcoded Databricks credential in the Airflow DAG before publishing.
- Rotate the hardcoded credential.
- Exclude generated logs and configuration files that may contain sensitive information.
- Configure Docker services through local environment settings.
- Use separate development and production configuration.

## 10. Database Design

### Source Tables

Historical source imports contained **42,796 rows**:

| Table | Primary key | Rows |
|---|---|---:|
| `customers` | `customer_id` | 2,000 |
| `stores` | `store_id` | 25 |
| `products` | `product_id` | 500 |
| `employees` | `employee_id` | 250 |
| `orders` | `order_id` | 10,000 |
| `order_items` | `order_item_id` | 30,021 |

### Logical Relationships

- Customers place orders.
- Stores receive orders.
- Stores have employees.
- Orders contain order items.
- Order items reference products.

The supplied DDL defines primary keys; these logical relationships are not enforced through foreign key constraints.

### Lakehouse Layers

| Layer | Design |
|---|---|
| `wallmart.bronze` | Six ingested source entities |
| `wallmart.silver_t` | Six incremental entity models |
| `wallmart.silver_b` | Business One Big Table, `obt_b` |
| `wallmart.gold` | Ephemeral projections, five SCD Type 2 dimensions, and `fact_orders` |

The incremental models use entity keys and an `updated_timestamp` watermark. The snapshots use a timestamp strategy to preserve historical changes.

## 11. Testing and Validation

Defined data tests include:

- Not-null and uniqueness checks for `orders_t.order_id`.
- Not-null checks for `products_t.product_id`.
- A product uniqueness test filtered to records with `price > 0`.
- A warning-level OBT test for missing join identifiers.

Historical logs through **24 November 2026** show successful execution of the six technical Silver models, business Silver model, defined data tests, and five snapshots.

These results are historical evidence rather than a fresh runtime audit. The snapshot command succeeded, but Airflow subsequently recorded an authentication error while pushing XCom.

Source freshness is not currently an effective validation gate because freshness settings are absent.

## 12. Deployment

### Docker-Based Local Deployment

Docker Compose runs the Airflow platform and its supporting infrastructure.

| Service | Purpose |
|---|---|
| `airflow-apiserver` | API server and operational interface |
| `airflow-scheduler` | Schedules tasks |
| `airflow-dag-processor` | Parses DAG definitions |
| `airflow-worker` | Executes Celery tasks |
| `airflow-triggerer` | Handles deferred tasks |
| `redis` | Celery task broker |
| `postgres` | Airflow metadata database |
| `airflow-init` | Initializes the environment |

The configuration also defines optional CLI and Flower monitoring services.

After configuring local credentials and dbt profiles, build and start from the `airflow` directory:

```powershell
docker compose build
docker compose up airflow-init
docker compose up -d
```

Check service status and logs:

```powershell
docker compose ps
docker compose logs --tail 100
```

Stop the local environment:

```powershell
docker compose down
```

The Airflow operational interface is available at [localhost:8080](http://localhost:8080).

The Compose environment includes the Airflow API server, scheduler, DAG processor, worker, triggerer, Redis, and PostgreSQL metadata database.

### Production Deployment

## 13. Version Control Workflow

Recommended workflow:

1. Maintain the stable project version on `main`.
2. Create a branch for each change.
3. Validate affected models and tests.
4. Review the diff for credentials and generated files.
5. Open a pull request describing the change and validation.
6. Merge after review.

Version-control the source DDL, sanitized orchestration code, Docker build configuration, Compose configuration, dbt models, tests, snapshots, dependency files, and architecture documentation.

Exclude credentials, virtual environments, Airflow logs, and generated dbt output.

## 14. Current Status and Limitations

The core pipeline has historical execution evidence for ingestion, Silver transformations, tests, and snapshots. A historical `fact_orders` build also exists.

Current limitations include:

- The Python CSV loader remains unfinished.
- The Databricks ingestion implementation is not included in the inspected local source.
- Airflow contains Gold selectors that matched no nodes.
- Source freshness settings are missing.
- A recorded Airflow XCom authentication failure prevents claiming a fully healthy end-to-end run.
- Joining employees by store can multiply order-item rows and inflate measures.
- Order totals repeat at the joined line grain and require careful aggregation.
- Strict timestamp watermarks can miss late-arriving changes or records sharing the latest timestamp.
- Hardcoded relation names reduce dbt dependency tracking and portability.
- Database-write integration tests and financial reconciliation tests are absent.
- The Docker dependency configuration needs verification for the imported Databricks SDK.
- The S3 reviews connector and downstream integration require further documentation.

## 15. Key Engineering Learnings

- **Python and Neon PostgreSQL connectivity:** Understanding secure connection configuration, explicit environment loading, and the distinction between pooled query connections and direct loading connections. The Python loader still requires completion.
- **PostgreSQL as the source of truth:** Maintaining relational source entities separately from analytical transformations.
- **Databricks Bronze ingestion:** Connecting the operational source to a lakehouse ingestion layer.
- **dbt technical Silver transformations:** Building incremental entity models using primary keys and update timestamps.
- **dbt business Silver modeling:** Combining related entities into a One Big Table while checking join cardinality and analytical grain.
- **Gold modeling:** Using ephemeral SQL projections alongside persisted facts and SCD Type 2 snapshots.
- **Docker and Docker Compose:** Packaging dependencies and coordinating the local Airflow services.
- **Layer-specific debugging:** Investigating data tests, model selection, credentials, dependencies, and orchestration failures separately.
- **Validation quality:** Recognizing that a successful task can still process no models or perform no freshness checks.
- **Analytical correctness:** Checking row counts and aggregation grain before trusting business measures.

## 16. Future Improvements

- Complete and validate the Python loader.
- Correct the Airflow model selectors and verify end-to-end execution.
- Configure meaningful source freshness checks.
- Resolve the recorded Airflow authentication failure.
- Correct employee joins and validate order-item grain.
- Add integration tests for database writes.
- Add source-to-target reconciliation and financial total checks.
- Improve error handling and operational logging.
- Add ingestion polling timeouts and bounded retries.
- Verify Docker image dependencies.
- Add automated testing to the GitHub workflow.
- Improve observability for pipeline duration, failures, freshness, and row counts.
- Replace hardcoded table references with dbt dependency references where appropriate.
- Document and validate the S3 reviews streaming implementation.
