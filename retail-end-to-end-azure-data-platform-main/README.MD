<div align="center">

# 🛒 Retail Sales & Performance Analytics
### End-to-End Azure Data Engineering Project

**A production-style retail analytics platform — from raw multi-source data to a live executive Power BI dashboard, built entirely on Microsoft Azure.**

![Azure](https://img.shields.io/badge/Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Azure Data Factory](https://img.shields.io/badge/Azure%20Data%20Factory-0062AD?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=for-the-badge&logo=delta&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)

📄 **[Full Project Report (PDF)](./Retail_Sales_Performance_Analytics_Detailed_Project_Report.pdf)** &nbsp;•&nbsp;
📊 **[Executive Presentation (PPTX)](./Retail_Sales_Performance_Analytics_Executive_Presentation.pptx)** &nbsp;•&nbsp;
📈 **[Power BI Dashboard (.pbix)](<./RETAIL_PROJECT_DASHBOARD%20-%20UPGADED.pbix>)**

</div>

---

## 📑 Table of Contents
- [Overview](#-overview)
- [Business Problem](#-business-problem)
- [Architecture](#-architecture)
- [Dataset](#-dataset)
- [Tools & Technologies](#-tools--technologies)
- [What Was Built](#-what-was-built)
- [Dashboard](#-dashboard)
- [How to Run This Project](#-how-to-run-this-project)
- [Results & Conclusion](#-results--conclusion)
- [Future Work](#-future-work)
- [Author & Contact](#-author--contact)

---

## 📖 Overview

This project simulates a real-world data engineering engagement for a retail client operating multiple stores. The client's Transaction, Product, and Store data lived in Azure SQL, while Customer data was only available through a separate JSON API — so reporting required manual, one-off data pulls with no single source of truth.

The solution built here is a fully automated, layered pipeline:

**Azure SQL + JSON API → Azure Data Factory → Azure Data Lake Storage Gen2 → Azure Databricks (Bronze/Silver/Gold) → Power BI**

On top of the base pipeline, six production-oriented upgrades were added: secure secret management via Key Vault, incremental Delta MERGE upserts, data-quality quarantine, direct Power BI connectivity to the Gold layer, a proper date dimension with DAX measures, and dataset-driven business insights.

## 🎯 Business Problem

- Consolidate data arriving from multiple, disparate sources into a single Data Lake.
- Transaction, Store, and Product data live in an Azure SQL Database; Customer data arrives separately via a public JSON API.
- Once consolidated, the data must be cleaned, modeled, and made available for business reporting — with no manual pulls and no silently-dropped bad records.

## 🏗 Architecture

<div align="center">
<img src="SCREENSHOTS/architecture_diagram.png" alt="Retail Azure Architecture Diagram" width="100%">
</div>

**Flow explained:**
1. **Azure Data Factory** copies Transaction, Store, and Product data from Azure SQL, and Customer data from a GitHub-hosted JSON API, into the **Bronze** layer of ADLS Gen2 as Parquet.
2. **Databricks (Bronze)** validates every incoming transaction row against a quality rule matrix and routes failures to an auditable quarantine path instead of dropping them.
3. **Databricks (Silver)** casts types, deduplicates customers, joins all four entities into a star schema, and applies **incremental Delta MERGE upserts** on `transaction_id` — so re-running the pipeline never duplicates data.
4. **Databricks (Gold)** recomputes three analytical marts (daily sales, category performance, store/product KPIs) straight from validated Silver data.
5. **Power BI** connects live to the Gold layer via Power Query and serves the **Executive Retail Overview** dashboard.

## 🗃 Dataset

| Entity | Source | Key Fields | Notes |
|---|---|---|---|
| Transaction | Azure SQL Database | transaction_id, customer_id, product_id, store_id, quantity, transaction_date | Fact table |
| Product | Azure SQL Database | product_id, product_name, category, price | Dimension |
| Store | Azure SQL Database | store_id, store_name, location | Dimension (Bangalore, Delhi, Chennai) |
| Customer | GitHub-hosted JSON API | customer_id, first_name, last_name, email, city, registration_date | Dimension, fetched over HTTP |

<div align="center">
<img src="SCREENSHOTS/Screenshot 2026-09-13 134125.png" alt="Azure SQL Query Editor — Product table" width="85%">
<br><sub><b>Azure SQL Query Editor</b> confirming the Product table (10 rows: product_id, product_name, category, price)</sub>
</div>

Final Gold-layer volume: **30 transactions · 101 units sold · $134.57K gross revenue**, spanning 3 cities and multiple product categories.

## 🛠 Tools & Technologies

`Azure SQL Database` · `Azure Data Factory` · `Azure Data Lake Storage Gen2` · `Azure Databricks (PySpark)` · `Delta Lake` · `Azure Key Vault` · `Power BI` · `Power Query (M)` · `DAX` · `GitHub`

## 🔨 What Was Built

### 1️⃣ Ingestion — Azure Data Factory

One pipeline (`pipeline1`), four chained **Copy Data** activities: `transaction → product → store → customer`, each depending on the previous activity's success. SQL sources use `AzureSqlSource`; the customer feed uses `JsonSource` over `HttpReadSettings`. All sinks write Parquet to the matching Bronze sub-folder. Linked service credentials (SQL password, storage account key) are referenced as `SecureString` / Key Vault values — never hardcoded.

<div align="center">
<img src="SCREENSHOTS/Screenshot 2026-09-13 133917.png" alt="ADF pipeline canvas" width="85%">
<br><sub><b>adf-retail-srl / pipeline1</b> — four chained Copy data activities</sub>
<br><br>
<img src="SCREENSHOTS/Screenshot 2026-09-13 134833.png" alt="ADF pipeline run succeeded" width="85%">
<br><sub>All four activities <b>Succeeded</b> — 18–22 seconds each, on AutoResolveIntegrationRuntime</sub>
</div>

### 2️⃣ Storage — ADLS Gen2 (Bronze / Silver / Gold / Gold Marts)

A hierarchical-namespace storage account (`retailprojectsrl`) with a `retail` container, organized into four top-level zones so every refinement stage is independently auditable.

<div align="center">
<img src="SCREENSHOTS/Screenshot 2026-09-13 133844.png" alt="ADLS container zones" width="85%">
<br><sub>The <code>retail</code> container — <b>bronze</b>, <b>gold</b>, <b>gold_marts</b>, and <b>silver</b> top-level directories</sub>
</div>

### 3️⃣ Bronze Layer — Ingestion + Data Quality Quarantine

Reads raw Parquet from all four Bronze sub-folders using a reusable loader function. Validates `transaction_id`, `quantity`, `customer_id`, and `transaction_date` on every row. Invalid rows are **never dropped** — they're tagged with a specific failure reason and routed to `quarantine/transaction` for audit.

### 4️⃣ Silver Layer — Cleaning, Star Schema Join & Incremental MERGE

Type-casts every field, deduplicates customers on `customer_id`. Inner-joins Transaction ⋈ Customer ⋈ Product ⋈ Store and derives `total_amount` (quantity × price). A second notebook replaces the original overwrite-style write with an **idempotent Delta MERGE** on `transaction_id` — implemented two ways: the classic `DeltaTable` API and a serverless-compatible SQL `FULL OUTER JOIN` fallback.

### 5️⃣ Gold Layer — Analytical Marts

- **Daily Sales Summary** (by transaction_date) — feeds the dashboard's revenue trend.
- **Category Performance Summary** (by category) — revenue and units per category.
- **Store & Product KPI Mart** (date × product × store) — granular drill-through grain.

All three marts are registered as SQL views for direct reconciliation and querying.

### 6️⃣ Security

ADLS storage keys and SQL credentials retrieved from **Azure Key Vault** via Databricks Secret Scope, with a widget-parameter fallback only for interactive testing.

## 📊 Dashboard

**Executive Retail Overview** — connects directly to the Gold layer via Power Query (`AzureStorage.DataLake()`), no manual CSV staging.

- KPI cards: Gross Revenue, Units Sold, Total Transactions, Avg Order Value (AOV) — each with a month-over-month trend.
- Monthly Revenue Trend (line chart), Sales by Store, Category Split by units sold.
- Top Products by Revenue, City-wise Revenue & Performance table.
- Filters on category, store, location, and product; drill-through and cross-report filtering enabled.

<div align="center">
<img src="SCREENSHOTS/Screenshot 2026-09-13 135031.png" alt="Power BI Executive Retail Overview dashboard" width="95%">
<br><sub><b>Executive Retail Overview</b> — Gross Revenue $134.57K · Units Sold 101 · Transactions 30 · AOV $4.49K</sub>
<br><br>
<img src="SCREENSHOTS/Screenshot 2026-09-13 135156.png" alt="Power Query direct ADLS connection" width="85%">
<br><sub>Power Query connecting directly to ADLS via <code>AzureStorage.DataLake()</code> — no manual CSV staging</sub>
</div>

## ▶️ How to Run This Project

```
retail-end-to-end-azure-data-platform/
├── adf/                  → Data Factory pipeline + linked service JSON definitions
├── databricks/           → 01_bronze_ingestion.py, 02_silver_transform.py,
│                          03_silver_merge.py, 04_gold_aggregation.py
├── SCREENSHOTS/          → Evidence screenshots + architecture diagram
├── RETAIL_PROJECT_DASHBOARD - UPGADED.pbix
├── Retail_Sales_Performance_Analytics_Detailed_Project_Report.pdf
├── Retail_Sales_Performance_Analytics_Executive_Presentation.pptx
└── README.md
```

1. **Provision resources**: an Azure SQL Database (Product/Store/Transaction tables + sample data), an ADLS Gen2 storage account with a `retail` container (`bronze/`, `silver/`, `gold/`, `gold_marts/`), and a Databricks workspace.
2. **Deploy the pipeline**: import the linked services and `pipeline1` definition from `adf/` into your Data Factory instance, pointing the connections at your own SQL server and storage account.
3. **Run the pipeline** in Debug mode to land Bronze Parquet files, then Publish.
4. **Run the notebooks in order** on Databricks: `01_bronze_ingestion.py` → `02_silver_transform.py` → `03_silver_merge.py` (optional, for incremental runs) → `04_gold_aggregation.py`.
5. **Open the dashboard**: launch `RETAIL_PROJECT_DASHBOARD - UPGADED.pbix` in Power BI Desktop and refresh — it connects directly to the `gold_marts` folder in ADLS.

## ✅ Results & Conclusion

| KPI | Value | MoM Change |
|---|---|---|
| Gross Revenue | **$134.57K** | ▲ +12.4% |
| Units Sold | **101** | ▲ +8.1% |
| Total Transactions | **30** | ▲ +5.3% |
| Avg Order Value (AOV) | **$4,485.69** | ▲ +6.7% |

- **Bangalore** leads on both revenue ($42,186.91) and AOV ($7,031.15) among the three tracked cities.
- **Smartwatch** alone drives ~56% of total revenue — a concentration risk worth diversifying against.
- **Electronics** is the top category by unit volume (41 of 101 units), making it the primary category to protect from stockouts.

**Recommendations:** diversify promotion spend beyond the top SKU, study and replicate Bangalore's higher-basket-value drivers in lower-AOV cities, and prioritize Electronics stock availability — each tied to a specific KPI to track going forward (see the full report for the complete Observation → Insight → Recommendation → KPI breakdown).

## 🚀 Future Work

- Parameterize the ADF pipeline (single templated Copy activity + a metadata-driven `ForEach`) instead of one activity per table.
- Add CI/CD for the Databricks notebooks (Azure DevOps / GitHub Actions) instead of manual runs.
- Extend the Gold layer with a full `Dim_Date` table and additional DAX measures (YoY growth, rolling averages).
- Add automated data-quality alerting (e.g. Slack/Teams webhook) when the quarantine count crosses a threshold.
- Move to Unity Catalog for centralized governance and lineage across Bronze/Silver/Gold.

## 👤 Author & Contact

**Sahajahanur Rahman Laskar (Sahajan)** — Data Analyst

📧 connectingsrl@gmail.com &nbsp;|&nbsp; 💼 [LinkedIn](https://www.linkedin.com/in/sahajahanur-laskar/) &nbsp;|&nbsp; 💻 [GitHub](https://github.com/Sahajahanur)
