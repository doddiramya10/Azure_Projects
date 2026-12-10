# Fabric Pipeline Documentation

This document describes the Microsoft Fabric Data Factory pipeline used to orchestrate the Retail Optimization project.

## Pipeline Overview

Pipeline name:

```text
pl_retail_optimization
```

The pipeline automates the execution of the three Microsoft Fabric notebooks that implement the Bronze, Silver, and Gold layers.

Execution sequence:

```text
Run_Bronze_Ingestion
        ↓ On success
Run_Silver_Transformations
        ↓ On success
Run_Gold_Model
```

Each activity starts only after the previous activity has completed successfully.

## Business Purpose

The pipeline removes the need to run each notebook manually.

It provides a repeatable workflow that:

1. ingests the raw Walmart CSV files
2. creates Bronze Delta tables
3. cleans and enriches the data in Silver
4. creates analytics-ready Gold tables
5. records the execution status and duration
6. supports scheduled processing

## Pipeline Activities

### Run Bronze Ingestion

Activity name:

```text
Run_Bronze_Ingestion
```

Notebook:

```text
nb_bronze_ingestion
```

Purpose:

- reads the raw CSV files from the Lakehouse Files area
- parses headers and source data types
- interprets source `NA` values as nulls
- adds ingestion metadata
- writes the Bronze Delta tables

Output tables:

```text
bronze.sales
bronze.stores
bronze.features
```

Expected row counts:

| Table | Expected rows |
|---|---:|
| `bronze.sales` | 421,570 |
| `bronze.stores` | 45 |
| `bronze.features` | 8,190 |

### Run Silver Transformations

Activity name:

```text
Run_Silver_Transformations
```

Notebook:

```text
nb_silver_transformations
```

Dependency:

```text
Runs only when Run_Bronze_Ingestion succeeds
```

Purpose:

- reads the Bronze Delta tables
- standardizes column names
- validates business keys
- checks for duplicate records
- joins sales data to store attributes
- joins sales data to external weekly features
- validates missing matches
- writes the Silver Delta tables

Output tables:

```text
silver.sales
silver.stores
silver.features
silver.retail_sales
```

Expected row counts:

| Table | Expected rows |
|---|---:|
| `silver.sales` | 421,570 |
| `silver.stores` | 45 |
| `silver.features` | 8,190 |
| `silver.retail_sales` | 421,570 |

Expected quality checks:

```text
Duplicate sales keys: 0
Duplicate store keys: 0
Duplicate feature keys: 0
Missing store matches: 0
Missing feature matches: 0
```

### Run Gold Model

Activity name:

```text
Run_Gold_Model
```

Notebook:

```text
nb_gold_model
```

Dependency:

```text
Runs only when Run_Silver_Transformations succeeds
```

Purpose:

- reads the enriched Silver data
- creates the store dimension
- creates the department dimension
- creates the date dimension
- creates the weekly sales fact table
- writes the Gold Delta tables

Output tables:

```text
gold.dim_store
gold.dim_department
gold.dim_date
gold.fact_weekly_sales
```

Expected row counts:

| Table | Expected rows |
|---|---:|
| `gold.dim_store` | 45 |
| `gold.dim_department` | 81 |
| `gold.dim_date` | 143 |
| `gold.fact_weekly_sales` | 421,570 |

## Activity Dependencies

The pipeline uses success dependencies.

```text
Bronze succeeds
    ↓
Silver is allowed to start
    ↓
Silver succeeds
    ↓
Gold is allowed to start
```

If Bronze fails:

```text
Silver does not run
Gold does not run
```

If Silver fails:

```text
Gold does not run
```

This prevents downstream tables from being rebuilt from incomplete or invalid upstream data.

## Connection Configuration

The Notebook activities use a Fabric Notebook connection based on Workspace Identity.

Connection name:

```text
conn_notebook_workspace_identity
```

Workspace:

```text
retail-optimization-fabric
```

Authentication kind:

```text
Workspace identity
```

The workspace identity is active and has the Workspace Contributor role.

This allows the pipeline to execute notebooks without relying on an interactive user session.

## Workspace Identity Setup

The workspace identity configuration includes:

```text
Name: retail-optimization-fabric
State: Active
Role: Workspace Contributor
```

The identity is authorized to execute resources in the workspace.

The Notebook connection was created through:

```text
Notebook activity
→ Settings
→ Connection
→ Browse all
→ Notebook
→ Create new connection
→ Authentication kind: Workspace identity
```

## Notebook Activity Settings

Each Notebook activity uses:

```text
Connection:
conn_notebook_workspace_identity

Workspace:
retail-optimization-fabric
```

Notebook mapping:

| Activity | Notebook |
|---|---|
| `Run_Bronze_Ingestion` | `nb_bronze_ingestion` |
| `Run_Silver_Transformations` | `nb_silver_transformations` |
| `Run_Gold_Model` | `nb_gold_model` |

Base parameters are currently empty because the notebooks do not require runtime parameters.

## Spark Session Configuration

The pipeline initially encountered a Fabric capacity error when Silver attempted to create a new Spark session immediately after Bronze completed.

The solution was to:

- stop unused interactive notebook sessions
- enable high concurrency for pipeline notebooks
- assign the same session tag to all notebook activities
- allow the activities to reuse compatible Spark compute

Shared session tag:

```text
retail_optimization_pipeline
```

The same tag is configured for:

```text
Run_Bronze_Ingestion
Run_Silver_Transformations
Run_Gold_Model
```

## Capacity Failure Encountered

The first complete pipeline run failed during the Silver activity.

Error:

```text
TooManyRequestsForCapacity
HTTP Response code 430
```

Additional message:

```text
Failed to create Livy session for executing notebook.
This Spark job cannot be run because the Spark overall
capacity compute limit has been reached.
```

Observed execution:

| Activity | Result |
|---|---|
| Bronze ingestion | Succeeded |
| Silver transformations | Failed |
| Gold model | Did not run |

This confirmed that the pipeline dependencies were functioning correctly, because Gold did not start after Silver failed.

## Capacity Failure Resolution

The following actions resolved the issue:

1. stopped unused interactive Spark sessions
2. reviewed active Fabric jobs
3. enabled high concurrency for pipelines running multiple notebooks
4. added the same session tag to all three Notebook activities
5. waited for previous Spark compute to release
6. ran the pipeline only once
7. confirmed all three activities completed successfully

This case is preserved in:

```text
screenshots/pipeline_capacity_failure.png
```

## Successful Pipeline Run

After the capacity configuration was corrected, the full pipeline completed successfully.

Observed activity results:

| Activity | Status | Duration |
|---|---|---:|
| `Run_Bronze_Ingestion` | Succeeded | 1 minute 51 seconds |
| `Run_Silver_Transformations` | Succeeded | 1 minute 24 seconds |
| `Run_Gold_Model` | Succeeded | 1 minute 8 seconds |

Overall pipeline status:

```text
Succeeded
```

The successful run is preserved in:

```text
screenshots/pipeline_run_success.png
```

## Pipeline Validation

Before execution, the pipeline was validated using Fabric's Validate function.

Validation result:

```text
Your pipeline has been validated.
No errors were found.
```

Validation confirms that:

- all required Notebook fields are populated
- the Notebook connection is selected
- the workspace is selected
- each notebook is selected
- the dependency chain is valid

Validation does not guarantee that runtime capacity will be available. Runtime capacity issues must still be monitored separately.

## Schedule

A schedule was added to support automated pipeline execution.

The schedule configuration is preserved in:

```text
screenshots/pipeline_schedule.png
```

The schedule proves that the pipeline can run without manually opening and executing each notebook.

The source dataset is currently static, so frequent execution is not technically required. The schedule is included to demonstrate Fabric orchestration and automation skills.

## Monitoring

Pipeline executions can be reviewed through:

```text
Pipeline
→ Output
```

or:

```text
View run history
```

The Output section provides:

- pipeline run ID
- pipeline status
- activity name
- activity status
- run start time
- duration
- activity input
- activity output

The Fabric Monitoring hub can also be used to review:

- active notebook jobs
- failed jobs
- Spark capacity usage
- queued jobs
- historical pipeline runs

## Run Status Interpretation

Common statuses include:

| Status | Meaning |
|---|---|
| Succeeded | Activity completed successfully |
| Failed | Activity encountered an error |
| In progress | Activity is currently running |
| Queued | Activity is waiting for resources |
| Skipped | Dependency conditions were not satisfied |
| Cancelled | Execution was manually stopped |

## Row Count Validation After Automation

After a successful pipeline run, the following counts should remain unchanged.

### Bronze

```text
bronze.sales: 421570
bronze.stores: 45
bronze.features: 8190
```

### Silver

```text
silver.sales: 421570
silver.stores: 45
silver.features: 8190
silver.retail_sales: 421570
```

### Gold

```text
gold.dim_store: 45
gold.dim_department: 81
gold.dim_date: 143
gold.fact_weekly_sales: 421570
```

Validation evidence is stored in:

```text
screenshots/bronze_validation_counts.png
screenshots/silver_validation_counts.png
screenshots/gold_validation_counts.png
```

## Idempotency

The notebooks currently write the Delta tables using overwrite mode.

```text
mode("overwrite")
```

This means rerunning the pipeline replaces the existing tables instead of appending duplicate records.

For the current static Kaggle dataset, this produces repeatable and consistent results.

A production pipeline with regularly arriving source data would require a different strategy, such as:

- incremental ingestion
- append processing
- Delta merge operations
- watermark tracking
- partitioned processing
- pipeline parameters
- audit tables

## Current Pipeline Limitations

The current pipeline is suitable for a portfolio and learning project, but it is not yet a complete production implementation.

Current limitations include:

- static source files
- full-table overwrite processing
- no incremental load
- no watermark control table
- no notification activity
- no automated data-quality failure branch
- no separate development, test, and production workspaces
- trial-capacity compute limits

These limitations are documented deliberately rather than hidden.

## Future Production Enhancements

A future version could include:

- parameterized source paths
- incremental ingestion
- Delta merge logic
- control and audit tables
- execution timestamps
- rejected-record handling
- conditional validation activities
- failure notifications
- environment-specific configuration
- deployment pipelines
- Git integration
- CI/CD
- service-level monitoring

## Evidence Files

The following files provide permanent evidence of the pipeline implementation:

```text
screenshots/pipeline_capacity_failure.png
screenshots/pipeline_run_success.png
screenshots/pipeline_schedule.png
screenshots/bronze_validation_counts.png
screenshots/silver_validation_counts.png
screenshots/gold_validation_counts.png
```

## Final Outcome

The pipeline successfully automates the complete medallion workflow:

```text
Raw CSV files
    ↓
Bronze ingestion
    ↓
Silver transformation and enrichment
    ↓
Gold dimensional model
```

The implementation demonstrates:

- Fabric Data Factory pipelines
- Notebook activities
- activity dependencies
- workspace identity authentication
- automated notebook execution
- Spark session reuse
- capacity troubleshooting
- pipeline validation
- scheduling
- monitoring
- repeatable end-to-end processing