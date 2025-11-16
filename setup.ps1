# PowerShell setup script for Windows
# This script helps set up the MLOps project environment

Write-Host "Setting up MLOps NASA APOD ETL Pipeline..." -ForegroundColor Green

# Create necessary directories
Write-Host "Creating directories..." -ForegroundColor Yellow
$directories = @("dags", "logs", "plugins", "data", "git_repo")
foreach ($dir in $directories) {
    if (-not (Test-Path $dir)) {
        New-Item -ItemType Directory -Path $dir | Out-Null
        Write-Host "Created directory: $dir" -ForegroundColor Cyan
    } else {
        Write-Host "Directory already exists: $dir" -ForegroundColor Gray
    }
}

# Create .env file if it doesn't exist
if (-not (Test-Path ".env")) {
    Write-Host "Creating .env file..." -ForegroundColor Yellow
    "AIRFLOW_UID=50000" | Out-File -FilePath ".env" -Encoding utf8
    Write-Host "Created .env file with AIRFLOW_UID=50000" -ForegroundColor Cyan
} else {
    Write-Host ".env file already exists" -ForegroundColor Gray
}

# Check if Docker is running
Write-Host "`nChecking Docker..." -ForegroundColor Yellow
try {
    docker version | Out-Null
    Write-Host "Docker is running!" -ForegroundColor Green
} catch {
    Write-Host "ERROR: Docker is not running or not installed!" -ForegroundColor Red
    Write-Host "Please install Docker Desktop and ensure it's running." -ForegroundColor Red
    exit 1
}

# Check if Docker Compose is available
try {
    docker-compose version | Out-Null
    Write-Host "Docker Compose is available!" -ForegroundColor Green
} catch {
    Write-Host "ERROR: Docker Compose is not available!" -ForegroundColor Red
    exit 1
}

Write-Host "`nSetup complete! Next steps:" -ForegroundColor Green
Write-Host "1. Start the services: docker-compose up -d" -ForegroundColor Cyan
Write-Host "2. Wait for services to initialize (this may take a few minutes)" -ForegroundColor Cyan
Write-Host "3. Access Airflow UI at: http://localhost:8080" -ForegroundColor Cyan
Write-Host "   Username: airflow" -ForegroundColor Cyan
Write-Host "   Password: airflow" -ForegroundColor Cyan
Write-Host "4. Unpause the 'nasa_apod_etl_pipeline' DAG in the Airflow UI" -ForegroundColor Cyan

