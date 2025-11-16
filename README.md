# MLOps Assignment 3

NASA APOD ETL Pipeline with DVC Versioning

This project implements a complete MLOps pipeline using Apache Airflow, DVC, PostgreSQL, and Docker.

## Overview

This assignment demonstrates the integration of essential MLOps tools—Airflow, Astronomer, DVC, and Postgres—within a unified, containerized environment. The pipeline builds a robust, reproducible Extract, Transform, Load (ETL) pipeline.

## Pipeline Architecture

The Airflow DAG (`nasa_apod_etl_pipeline`) executes five sequential steps:

1. **Data Extraction (E)**: Retrieves daily data from NASA APOD API
2. **Data Transformation (T)**: Selects and structures fields (date, title, url, explanation) into a Pandas DataFrame
3. **Data Loading (L)**: Persists data to both PostgreSQL database and CSV file simultaneously
4. **Data Versioning (DVC)**: Versions the CSV file using DVC, creating metadata files (.dvc)
5. **Code Versioning (Git)**: Commits DVC metadata files to Git for data lineage tracking

## Technology Stack

- **Apache Airflow**: Workflow orchestration
- **PostgreSQL**: Relational database for data storage
- **DVC (Data Version Control)**: Data versioning and lineage
- **Docker**: Containerized deployment
- **Python**: Pipeline implementation with pandas, requests, psycopg2

## Setup

1. Build and start the containers:
   ```bash
   docker-compose up -d
   ```

2. Access Airflow UI:
   - URL: http://localhost:8080
   - Username: airflow
   - Password: airflow

3. The DAG will run daily at the scheduled time, or can be triggered manually from the Airflow UI.

## Project Structure

```
.
├── dags/
│   └── nasa_apod_etl_dag.py      # Main Airflow DAG
├── data/
│   └── apod_data.csv              # Generated CSV data
├── git_repo/
│   └── data/
│       ├── apod_data.csv          # DVC versioned data
│       └── apod_data.csv.dvc      # DVC metadata
├── docker-compose.yml             # Docker services configuration
├── Dockerfile                     # Custom Airflow image
├── requirements.txt               # Python dependencies
└── init_postgres.sql              # PostgreSQL initialization
```

## Key Learning Outcomes

- **Orchestration Mastery**: Complex, dependent workflows using Apache Airflow
- **Data Integrity**: Concurrent loading into PostgreSQL and CSV file storage
- **Data Lineage**: DVC + Git integration for reproducible data artifacts
- **Containerized Deployment**: Custom Docker image with all necessary libraries

## License

This project is part of an academic assignment.

