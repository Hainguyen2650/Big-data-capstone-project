# Big Data Capstone: Financial Disclosures

This repository contains the SSC disclosure crawler and the Spark-to-Iceberg Bronze pipeline. The project has its own Kubernetes cluster, **`k3d-big-data-capstone`** (1 server + 2 agents).

## Data flow

```text
SSC → Airflow → PostgreSQL manifest + MinIO raw PDFs
                         ↓
               Spark on k3d Kubernetes
             PyMuPDF + PaddleOCR/PP-Structure
                         ↓
            MinIO lakehouse bucket (Parquet)
             Iceberg tables registered in Nessie
```

PostgreSQL holds disclosure metadata and extraction status. The raw PDFs stay in `big-data-capstone-disclosures`. Bronze table data and Iceberg metadata go to `big-data-capstone-lakehouse`. Nessie is the catalog and has a browser UI; it does not store PDF or Parquet data.

## Start here

- [Bronze pipeline: deployment, schema, run and UI](docs/BRONZE_PIPELINE.md)
- [System architecture checkpoint notes](docs/SYSTEM_ARCHITECTURE_CHECKPOINT.md)
- [Slide review for the checkpoint](SLIDE_REVISION_GUIDE.md)
- [Airflow crawler](airflow/README.md)
- [Spark and k3d smoke test](spark/README.md)

## Current status

- The project k3d cluster is healthy and Spark Pi has completed with two executors.
- Nessie is deployed in `big-data-capstone` with a persistent RocksDB store.
- The lakehouse bucket exists in the configured MinIO instance.
- The Spark Bronze job has completed an end-to-end run for VPH pages 8, 9, and 11. It wrote 3 page rows to Iceberg table `nessie.bronze.pdf_pages`; MinIO contains Parquet data and Iceberg metadata, and the PostgreSQL ledger marks the document `partial` for later full extraction.
- The SSC crawler remains paused. Bronze extraction is bounded and is started manually until OCR throughput and quality have been measured.

Keep credentials in `airflow/.env` and Kubernetes Secret `bronze-runtime`; never commit either.
