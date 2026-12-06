# Phase 1: learning notes

## Getting started
Databricks Free Edition: sign up with an email, no card. Open the workspace, find the catalog name in Catalog explorer (the notebooks assume `workspace`), create a schema and a volume, upload CSVs to the volume, attach a notebook to serverless compute.

## Billing safety
Free Edition has no payment method on file, so it cannot bill. It has quotas (serverless compute, 5 concurrent job tasks) instead of charges. Snowflake uses a trial of free credits with no card. Nothing else in the project is a paid service.

## Official tutorial used
- Databricks: Get started with Free Edition and the notebook quick start (docs.databricks.com).
- Snowflake: Load data from a local file with Snowsight (docs.snowflake.com/en/user-guide/data-load-internal-tutorial).

## Comparison
| | Databricks | Snowflake | AWS (S3, Glue, Athena) | Azure (ADLS, Synapse, SQL) |
| --- | --- | --- | --- | --- |
| Centre of gravity | Spark and Delta lakehouse | SQL warehouse | Many separate services | Many separate services |
| Good at | Heavy transforms, ML, notebooks | SQL serving, streams and tasks, sharing | Cheap object storage, flexibility | Microsoft ecosystem, Power BI |
| Free here | Free Edition | Trial credits | Needs card | Needs card |
| Role in this project | Primary | Serving layer | Slide only | Slide only |
