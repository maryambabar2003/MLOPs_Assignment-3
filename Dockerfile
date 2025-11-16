# Use official Apache Airflow image as base
FROM apache/airflow:2.10.0

# Switch to root to install system dependencies
USER root

# Install system dependencies for DVC and PostgreSQL
RUN apt-get update && apt-get install -y \
    git \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Switch back to airflow user
USER airflow

# Copy requirements file
COPY --chown=airflow:root requirements.txt /requirements.txt

# Install Python dependencies
RUN pip install --no-cache-dir -r /requirements.txt

