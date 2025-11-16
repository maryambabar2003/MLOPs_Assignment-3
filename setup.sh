#!/bin/bash
# Setup script for Linux/Mac
# This script helps set up the MLOps project environment

echo "Setting up MLOps NASA APOD ETL Pipeline..."

# Create necessary directories
echo "Creating directories..."
for dir in dags logs plugins data git_repo; do
    if [ ! -d "$dir" ]; then
        mkdir -p "$dir"
        echo "Created directory: $dir"
    else
        echo "Directory already exists: $dir"
    fi
done

# Create .env file if it doesn't exist
if [ ! -f ".env" ]; then
    echo "Creating .env file..."
    echo "AIRFLOW_UID=$(id -u)" > .env
    echo "Created .env file with AIRFLOW_UID=$(id -u)"
else
    echo ".env file already exists"
fi

# Check if Docker is running
echo ""
echo "Checking Docker..."
if ! docker version > /dev/null 2>&1; then
    echo "ERROR: Docker is not running or not installed!"
    echo "Please install Docker and ensure it's running."
    exit 1
fi
echo "Docker is running!"

# Check if Docker Compose is available
if ! docker-compose version > /dev/null 2>&1 && ! docker compose version > /dev/null 2>&1; then
    echo "ERROR: Docker Compose is not available!"
    exit 1
fi
echo "Docker Compose is available!"

echo ""
echo "Setup complete! Next steps:"
echo "1. Start the services: docker-compose up -d"
echo "2. Wait for services to initialize (this may take a few minutes)"
echo "3. Access Airflow UI at: http://localhost:8080"
echo "   Username: airflow"
echo "   Password: airflow"
echo "4. Unpause the 'nasa_apod_etl_pipeline' DAG in the Airflow UI"

