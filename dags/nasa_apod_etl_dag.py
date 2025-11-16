"""
NASA APOD ETL Pipeline DAG
This DAG implements a complete ETL pipeline with 5 sequential steps:
1. Extract data from NASA APOD API
2. Transform the data into a clean format
3. Load data to PostgreSQL and CSV file
4. Version control with DVC
5. Git commit of DVC metadata
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests
import pandas as pd
import os
import subprocess
import json
from pathlib import Path

# Default arguments for the DAG
default_args = {
    'owner': 'mlops',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
dag = DAG(
    'nasa_apod_etl_pipeline',
    default_args=default_args,
    description='NASA APOD ETL Pipeline with DVC versioning',
    schedule_interval=timedelta(days=1),  # Run daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['nasa', 'etl', 'dvc', 'postgres'],
)

# Constants
NASA_API_URL = "https://api.nasa.gov/planetary/apod?api_key=DEMO_KEY"
DATA_DIR = "/opt/airflow/data"
CSV_FILE = os.path.join(DATA_DIR, "apod_data.csv")
GIT_REPO_DIR = "/opt/airflow/git_repo"


def extract_nasa_data(**context):
    """
    Step 1: Extract data from NASA APOD API
    """
    print(f"Extracting data from NASA APOD API: {NASA_API_URL}")
    
    try:
        response = requests.get(NASA_API_URL, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        print(f"Successfully extracted data: {data.get('title', 'No title')}")
        
        # Store in XCom for next task
        context['ti'].xcom_push(key='raw_data', value=data)
        
        return data
    except Exception as e:
        print(f"Error extracting data: {str(e)}")
        raise


def transform_data(**context):
    """
    Step 2: Transform data - select specific fields and structure into DataFrame
    """
    print("Transforming data...")
    
    # Get raw data from previous task
    raw_data = context['ti'].xcom_pull(key='raw_data', task_ids='extract_data')
    
    if not raw_data:
        raise ValueError("No data received from extract step")
    
    # Select fields of interest
    fields_of_interest = ['date', 'title', 'url', 'explanation']
    
    # Create a clean structured record
    transformed_record = {
        'date': raw_data.get('date', ''),
        'title': raw_data.get('title', ''),
        'url': raw_data.get('url', ''),
        'explanation': raw_data.get('explanation', '')[:500]  # Limit explanation length
    }
    
    # Convert to DataFrame for easy handling
    df = pd.DataFrame([transformed_record])
    
    print(f"Transformed data shape: {df.shape}")
    print(f"Transformed data columns: {df.columns.tolist()}")
    
    # Store transformed data in XCom
    transformed_dict = df.to_dict('records')[0]
    context['ti'].xcom_push(key='transformed_data', value=transformed_dict)
    
    return transformed_dict


def load_data(**context):
    """
    Step 3: Load data to PostgreSQL and CSV file simultaneously
    """
    print("Loading data to PostgreSQL and CSV...")
    
    # Get transformed data
    transformed_data = context['ti'].xcom_pull(key='transformed_data', task_ids='transform_data')
    
    if not transformed_data:
        raise ValueError("No transformed data received")
    
    # Convert back to DataFrame for CSV operations
    df = pd.DataFrame([transformed_data])
    
    # Ensure data directory exists
    os.makedirs(DATA_DIR, exist_ok=True)
    
    # Load to CSV file
    file_exists = os.path.isfile(CSV_FILE)
    df.to_csv(CSV_FILE, mode='a', header=not file_exists, index=False)
    print(f"Data appended to CSV file: {CSV_FILE}")
    
    # Load to PostgreSQL
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Create table if it doesn't exist
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS apod_data (
        id SERIAL PRIMARY KEY,
        date DATE NOT NULL,
        title TEXT NOT NULL,
        url TEXT,
        explanation TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(date, title)
    );
    """
    
    postgres_hook.run(create_table_sql)
    
    # Insert data
    insert_sql = """
    INSERT INTO apod_data (date, title, url, explanation)
    VALUES (%(date)s, %(title)s, %(url)s, %(explanation)s)
    ON CONFLICT (date, title) DO UPDATE SET
        url = EXCLUDED.url,
        explanation = EXCLUDED.explanation;
    """
    
    postgres_hook.run(insert_sql, parameters=transformed_data)
    print("Data loaded to PostgreSQL successfully")
    
    # Store CSV file path in XCom for DVC step
    context['ti'].xcom_push(key='csv_file_path', value=CSV_FILE)
    
    return "Data loaded successfully"


def version_with_dvc(**context):
    """
    Step 4: Version control the CSV file using DVC
    """
    print("Versioning data with DVC...")
    
    csv_file_path = context['ti'].xcom_pull(key='csv_file_path', task_ids='load_data')
    
    if not csv_file_path or not os.path.exists(csv_file_path):
        raise FileNotFoundError(f"CSV file not found: {csv_file_path}")
    
    # Initialize DVC if not already initialized
    os.makedirs(GIT_REPO_DIR, exist_ok=True)
    os.chdir(GIT_REPO_DIR)
    
    # Check if DVC is initialized
    if not os.path.exists(os.path.join(GIT_REPO_DIR, '.dvc')):
        print("Initializing DVC repository...")
        subprocess.run(['dvc', 'init', '--no-scm'], check=True, cwd=GIT_REPO_DIR)
    
    # Ensure .gitignore exists and includes .dvc files appropriately
    gitignore_path = os.path.join(GIT_REPO_DIR, '.gitignore')
    if not os.path.exists(gitignore_path):
        with open(gitignore_path, 'w') as f:
            f.write('# DVC\n.dvc/\n*.dvc\n')
    
    # Add file to DVC
    # Copy CSV to DVC directory structure
    dvc_data_dir = os.path.join(GIT_REPO_DIR, 'data')
    os.makedirs(dvc_data_dir, exist_ok=True)
    
    csv_filename = os.path.basename(csv_file_path)
    dvc_csv_path = os.path.join(dvc_data_dir, csv_filename)
    
    # Copy the CSV file to DVC data directory
    import shutil
    shutil.copy2(csv_file_path, dvc_csv_path)
    
    print(f"Adding {dvc_csv_path} to DVC...")
    result = subprocess.run(
        ['dvc', 'add', dvc_csv_path],
        cwd=GIT_REPO_DIR,
        capture_output=True,
        text=True,
        check=True
    )
    
    print(f"DVC add output: {result.stdout}")
    
    # Fix .gitignore to allow .dvc files (they should be tracked)
    gitignore_path = os.path.join(GIT_REPO_DIR, '.gitignore')
    if os.path.exists(gitignore_path):
        with open(gitignore_path, 'r') as f:
            content = f.read()
        # Remove '*.dvc' from .gitignore if present, as DVC metadata files should be tracked
        if '*.dvc' in content:
            content = content.replace('*.dvc\n', '').replace('*.dvc', '')
            with open(gitignore_path, 'w') as f:
                f.write(content)
            print(f"Updated .gitignore to track .dvc files")
    
    # Get the .dvc file path
    dvc_file = f"{dvc_csv_path}.dvc"
    
    if os.path.exists(dvc_file):
        print(f"DVC metadata file created: {dvc_file}")
        context['ti'].xcom_push(key='dvc_file_path', value=dvc_file)
        return dvc_file
    else:
        raise FileNotFoundError("DVC metadata file was not created")


def commit_to_git(**context):
    """
    Step 5: Commit DVC metadata file to Git
    """
    print("Committing DVC metadata to Git...")
    
    dvc_file_path = context['ti'].xcom_pull(key='dvc_file_path', task_ids='version_with_dvc')
    
    if not dvc_file_path:
        raise ValueError("No DVC file path received")
    
    os.chdir(GIT_REPO_DIR)
    
    # Configure Git safe directory (required when repo is owned by different user)
    subprocess.run(['git', 'config', '--global', '--add', 'safe.directory', GIT_REPO_DIR], 
                   cwd=GIT_REPO_DIR, capture_output=True)
    
    # Initialize Git repository if not already initialized
    if not os.path.exists(os.path.join(GIT_REPO_DIR, '.git')):
        print("Initializing Git repository...")
        subprocess.run(['git', 'init'], check=True, cwd=GIT_REPO_DIR)
        
        # Configure Git user (required for commits)
        subprocess.run(['git', 'config', 'user.name', 'Airflow'], check=True, cwd=GIT_REPO_DIR)
        subprocess.run(['git', 'config', 'user.email', 'airflow@mlops.local'], check=True, cwd=GIT_REPO_DIR)
    else:
        # Configure Git user if not already set (required for commits)
        subprocess.run(['git', 'config', 'user.name', 'Airflow'], 
                      cwd=GIT_REPO_DIR, capture_output=True)
        subprocess.run(['git', 'config', 'user.email', 'airflow@mlops.local'], 
                      cwd=GIT_REPO_DIR, capture_output=True)
    
    # Add DVC metadata file and .gitignore
    print(f"Adding {dvc_file_path} to Git...")
    subprocess.run(['git', 'add', dvc_file_path], check=True, cwd=GIT_REPO_DIR)
    
    # Add .gitignore if it exists
    gitignore_path = os.path.join(GIT_REPO_DIR, '.gitignore')
    if os.path.exists(gitignore_path):
        subprocess.run(['git', 'add', gitignore_path], check=True, cwd=GIT_REPO_DIR)
    
    # Commit
    commit_message = f"Add DVC versioned data: {os.path.basename(dvc_file_path)} - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    
    try:
        result = subprocess.run(
            ['git', 'commit', '-m', commit_message],
            cwd=GIT_REPO_DIR,
            capture_output=True,
            text=True,
            check=True
        )
        print(f"Git commit successful: {result.stdout}")
        return "Committed to Git successfully"
    except subprocess.CalledProcessError as e:
        # If commit fails because there's nothing to commit, that's okay
        if "nothing to commit" in e.stderr.lower():
            print("Nothing new to commit (no changes)")
            return "No changes to commit"
        else:
            print(f"Git commit error: {e.stderr}")
            raise


# Create Postgres connection (will be set up via Airflow UI or environment)
# For now, we'll use the default connection from docker-compose

# Task definitions
extract_task = PythonOperator(
    task_id='extract_data',
    python_callable=extract_nasa_data,
    dag=dag,
)

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load_data',
    python_callable=load_data,
    dag=dag,
)

dvc_task = PythonOperator(
    task_id='version_with_dvc',
    python_callable=version_with_dvc,
    dag=dag,
)

git_task = PythonOperator(
    task_id='commit_to_git',
    python_callable=commit_to_git,
    dag=dag,
)

# Define task dependencies (sequential pipeline)
extract_task >> transform_task >> load_task >> dvc_task >> git_task

