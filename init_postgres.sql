-- Initialize PostgreSQL database for NASA APOD ETL pipeline
-- This script creates the necessary tables

-- Create apod_data table
CREATE TABLE IF NOT EXISTS apod_data (
    id SERIAL PRIMARY KEY,
    date DATE NOT NULL,
    title TEXT NOT NULL,
    url TEXT,
    explanation TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(date, title)
);

-- Create index on date for faster queries
CREATE INDEX IF NOT EXISTS idx_apod_data_date ON apod_data(date);

-- Grant permissions
GRANT ALL PRIVILEGES ON TABLE apod_data TO airflow;
GRANT USAGE, SELECT ON SEQUENCE apod_data_id_seq TO airflow;

