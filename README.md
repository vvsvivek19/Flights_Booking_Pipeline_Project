# ✈️ Flights Booking Data Pipeline

An end-to-end data engineering pipeline that ingests daily flight-booking CSV data from **Google Cloud Storage (GCS)**, transforms it with **Apache Spark on Dataproc Serverless**, and loads the results into **BigQuery** — all orchestrated by **Apache Airflow** running on **Cloud Composer** and deployed automatically via **GitHub Actions CI/CD**.

---

## 📌 Table of Contents

- [Architecture Overview](#architecture-overview)
- [Project Structure](#project-structure)
- [Pipeline Workflow](#pipeline-workflow)
- [Tech Stack](#tech-stack)
- [Environment Setup](#environment-setup)
- [CI/CD Pipeline](#cicd-pipeline)
- [Airflow Variables](#airflow-variables)
- [How to Run](#how-to-run)
- [Future Enhancements](#future-enhancements)

---

## Architecture Overview

```
┌────────────┐        ┌──────────────────────┐        ┌──────────────────────┐
│  CSV File  │───────▶│  Google Cloud Storage │───────▶│ Dataproc Serverless  │
│  (Source)   │        │       (GCS)           │        │   (PySpark Job)      │
└────────────┘        └──────────────────────┘        └──────────┬───────────┘
                                                                 │
                                                                 ▼
┌──────────────────────┐        ┌──────────────────────────────────────────┐
│  Cloud Composer      │        │            BigQuery                      │
│  (Airflow DAG)       │───────▶│  • transformed_flight_data               │
│  Orchestration       │        │  • route_insights                        │
└──────────────────────┘        │  • origin_insights                       │
                                └──────────────────────────────────────────┘
         ▲
         │
┌────────┴───────────┐
│  GitHub Actions     │
│  CI/CD Pipeline     │
└────────────────────┘
```

---

## Project Structure

```
Flights_Booking_Pipeline_Project/
├── airflow_job/
│   └── airflow_job.py           # Airflow DAG definition
├── spark_job/
│   └── spark_job.py             # PySpark transformation & aggregation logic
├── variables/
│   ├── dev/
│   │   └── variables.json       # Airflow variables for the DEV environment
│   └── prod/
│       └── variables.json       # Airflow variables for the PROD environment
├── .github/
│   └── workflows/
│       └── ci-cd.yaml           # GitHub Actions CI/CD workflow
└── README.md
```

---

## Pipeline Workflow

### 1. File Detection (Airflow Sensor)
The DAG starts with a **GCSObjectExistenceSensor** that polls for the arrival of a new `flight_booking.csv` file in the designated GCS source bucket.

### 2. Spark Processing (Dataproc Serverless)
Once the file is detected, a **DataprocCreateBatchOperator** submits a PySpark job to Dataproc Serverless. The Spark job performs:

| Step | Description |
|------|-------------|
| **Read** | Loads the raw CSV from GCS with schema inference |
| **Transform** | Adds `is_weekend` flag based on the day of the flight |
| | Categorises purchase lead time as *Last-Minute*, *Short-Term*, or *Long-Term* |
| | Computes a `booking_success_rate` per row |
| **Aggregate** | Generates **Route Insights** — total bookings, avg flight duration, avg stay length per route |
| | Generates **Booking Origin Insights** — total bookings, success rate, avg purchase lead per origin |
| **Load** | Writes all three DataFrames directly to BigQuery tables |

### 3. BigQuery Output Tables

| Table | Contents |
|-------|----------|
| `transformed_flight_data` | Enriched booking data with derived columns |
| `route_insights` | Aggregated metrics grouped by flight route |
| `origin_insights` | Aggregated metrics grouped by booking origin |

---

## Tech Stack

| Component | Technology |
|-----------|------------|
| **Orchestration** | Apache Airflow (Cloud Composer) |
| **Processing** | Apache Spark (Dataproc Serverless) |
| **Storage** | Google Cloud Storage (GCS) |
| **Data Warehouse** | BigQuery |
| **CI/CD** | GitHub Actions |
| **Language** | Python |
| **Cloud** | Google Cloud Platform (GCP) |

---

## Environment Setup

The project supports two isolated environments with separate Cloud Composer instances, BigQuery datasets, and Airflow variable files:

| Attribute | DEV | PROD |
|-----------|-----|------|
| Composer instance | `airflow-dev` | `airflow-prod` |
| BigQuery dataset | `flight_data_dev` | `flight_data_prod` |
| GCS source prefix | `source-dev/` | `source-prod/` |
| Variables file | `variables/dev/variables.json` | `variables/prod/variables.json` |

---

## CI/CD Pipeline

The GitHub Actions workflow (`.github/workflows/ci-cd.yaml`) automates deployment based on the branch being pushed:

| Branch | Target Environment | Actions Performed |
|--------|--------------------|-------------------|
| `dev` | DEV | Upload dev variables → Import into Airflow-Dev → Upload Spark job to GCS → Deploy DAG to Composer DEV |
| `main` | PROD | Upload prod variables → Import into Airflow-Prod → Upload Spark job to GCS → Deploy DAG to Composer PROD |

### Required GitHub Secrets

| Secret | Description |
|--------|-------------|
| `GCP_SA_KEY` | GCP Service Account key JSON for authentication |
| `GCP_PROJECT_ID` | GCP Project ID |

### Branching Strategy

```
dev  ──── push ──── deploy to DEV
 │
 └── merge/PR ──▶  main  ──── push ──── deploy to PROD
```

---

## Airflow Variables

Variables are stored as JSON files under `variables/` and imported into Cloud Composer during CI/CD. They control:

| Variable | Description |
|----------|-------------|
| `env` | Environment name (`dev` / `prod`) |
| `gcs_bucket` | GCS bucket for source data and Spark job |
| `bq_project` | BigQuery project ID |
| `bq_dataset` | BigQuery dataset name |
| `tables` | JSON object containing output table names (`transformed_table`, `route_insights_table`, `origin_insights_table`) |

---

## How to Run

### Prerequisites
- A GCP project with the following APIs enabled: **Dataproc**, **BigQuery**, **Cloud Storage**, **Cloud Composer**
- Two Cloud Composer environments (`airflow-dev`, `airflow-prod`) in `us-east4`
- A GCS bucket with the source CSV placed at `gs://<bucket>/source-<env>/flight_booking.csv`
- A GitHub repository with the required secrets configured

### Local Development
```bash
# Clone the repository
git clone https://github.com/vvsvivek19/Flights_Booking_Pipeline_Project.git
cd Flights_Booking_Pipeline_Project

# Work on the dev branch
git checkout dev

# Make changes, then push to trigger CI/CD
git add .
git commit -m "your message"
git push origin dev
```

### Deploying to Production
```bash
# Merge dev into main
git checkout main
git merge dev
git push origin main
```

---

## Future Enhancements

- 📊 Add a **Looker / Data Studio** dashboard on top of the BigQuery tables
- 🧪 Add **data quality checks** (e.g., Great Expectations) before loading to BigQuery
- 📧 Add **Airflow email/Slack notifications** on DAG success or failure
- 🗂️ Partition BigQuery tables by date for improved query performance
- 🔒 Move service account credentials to **Workload Identity Federation** (keyless auth)
- 🧹 Add a **data archival** step to move processed CSVs to a cold-storage bucket
