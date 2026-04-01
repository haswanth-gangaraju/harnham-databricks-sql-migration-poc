# SQL Server to Azure Databricks Migration POC

**Role:** Data Engineer — Harnham (Azure Databricks Migration)
**Stack:** Azure Databricks · dbt · PySpark · SQL Server/T-SQL · SSRS · Tableau · Azure DevOps

---

## Architecture

```
SQL Server (Legacy)
  ├── Stored Procedures (T-SQL)
  ├── Views & Functions
  └── SSRS Reports
          │
          ▼  Migration Layer
  ┌─────────────────────────────────┐
  │  migration/tsql_rewriter.py     │  T-SQL → Databricks SQL analysis
  │  migration/pyspark_transformer.py│  PySpark equivalents of SQL logic
  └─────────────────────────────────┘
          │
          ▼  dbt Models (Databricks)
  ┌─────────────────────────────────┐
  │  dbt_models/staging/            │  Raw source normalisation
  │  dbt_models/intermediate/       │  Business logic (replaces SPs)
  │  dbt_models/mart/               │  BI-ready aggregations
  └─────────────────────────────────┘
          │
          ▼  Validation
  ┌─────────────────────────────────┐
  │  validation/migration_validator │  Row-count, column, distribution
  └─────────────────────────────────┘
          │
          ▼
  Azure Data Lake Gen2 (Delta Lake)
  Tableau / SSRS (Databricks SQL endpoints)
```

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Migration analysis | Python, T-SQL parser |
| Transformation engine | PySpark (DataFrame API, Delta Lake) |
| Modelling layer | dbt (staging/intermediate/mart) |
| Validation | Python, statistical comparison |
| CI/CD | Azure DevOps YAML pipelines |
| Target platform | Azure Databricks, Delta Lake |
| BI layer | Tableau (Databricks SQL), SSRS |

---

## Project Structure

```
harnham-databricks-sql-migration-poc/
├── migration/
│   ├── tsql_rewriter.py        # T-SQL pattern analysis & rewrite helpers
│   └── pyspark_transformer.py  # PySpark transformation equivalents
├── dbt_models/
│   ├── staging/                # Source normalisation models
│   ├── intermediate/           # Business logic (replaces stored procedures)
│   └── mart/                   # BI-facing aggregation models
├── validation/
│   └── migration_validator.py  # Row-count reconciliation & column comparison
├── tests/
│   ├── test_migration_validator.py
│   └── test_pyspark_transformer.py
├── azure-pipelines.yml         # CI/CD: dbt test + Databricks job deploy
└── requirements.txt
```

---

## Key Capabilities Demonstrated

1. **T-SQL to Databricks SQL rewrite** — pattern analysis (CTEs, window functions, joins)
2. **PySpark transformations** — DataFrame equivalents of SQL Server aggregate logic
3. **dbt model layers** — staging/intermediate/mart with test coverage
4. **Migration validation** — row-count reconciliation with tolerance, column-level comparison
5. **CI/CD pipeline** — automated dbt test execution + Databricks job validation
