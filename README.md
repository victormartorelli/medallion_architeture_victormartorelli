# Medallion Architecture Data Pipeline

## Overview
A robust data pipeline implementation using the **Medallion Architecture** pattern (Bronze → Silver → Gold layers) for processing brewery data from the OpenBreweryDB API.  
Built with **Apache Airflow, Python**, and modern data engineering best practices.

---

## Architecture

### Data Layers
- **Bronze:** Raw JSONL data extracted from API  
- **Silver:** Cleaned, typed data in Parquet format  
- **Gold:** Aggregated and enriched data

### Technology Stack
- **Orchestration:** Apache Airflow 2.9.2  
- **Processing:** Python, Pandas, PySpark  
- **Storage:** Local filesystem 
- **Database:** PostgreSQL  
- **Containerization:** Docker & Docker Compose  

---

## Project Structure
```
medallion_architecture/
├── airflow/
│   ├── dags/
│   │   └── brewery_pipeline.py      # Main Airflow DAG
│   ├── include/
│   │   ├── bronze/
│   │   │   └── extract_openbrewery_bronze.py
│   │   ├── silver/
│   │   │   └── bronze_to_silver.py
│   │   └── gold/
│   │       └── silver_to_gold.py
│   └── requirements.txt
├── tests/
│   └── test_transforms.py          # Unit tests
├── docker-compose.yml
├── Dockerfile
└── config.yaml                     # Pipeline configuration
```

---

## Quick Start

### Prerequisites
- Docker  
- Docker Compose  
- Git  

### Installation
Clone the repository:
```bash
git clone https://github.com/victormartorelli/medallion_architeture_victormartorelli.git
cd medallion_architeture_victormartorelli
```

Start the services:
```bash
make up
```

### Access Airflow UI
- Open: [http://localhost:8080](http://localhost:8080)  
- Login: `admin/admin`  

### Trigger the pipeline
- Enable the `brewery_data_pipeline` DAG  
- Trigger manually or wait for scheduled execution  

---

## Configuration

### Environment Variables
- `AIRFLOW__CORE__EXECUTOR`: LocalExecutor  
- `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`: PostgreSQL connection string  
- `PYTHONPATH`: Python path for custom modules  

### config.yaml Structure
```yaml
lake_root: /opt/airflow/data_lake
api:
  base_url: https://api.openbrewerydb.org/v1/breweries
  per_page: 50
  max_pages: 3
task:
  bronze_output_dir: bronze
  silver_output_dir: silver
  gold_output_dir: gold
```

---

## Pipeline Tasks

### 1. Bronze Layer Extraction
- Fetches data from OpenBreweryDB API  
- Stores raw JSONL files partitioned by ingestion date  
- Handles pagination and error handling  

### 2. Silver Layer Transformation
- Reads JSONL files from Bronze layer  
- Performs data cleaning and type conversion  
- Stores as Parquet format for efficient querying  
- Handles null values and data quality checks  

### 3. Gold Layer Enrichment
- Creates business-ready aggregates  
- Implements data validation rules  
- Generates optimized datasets for analytics  

---

## Testing

Run the test suite:
```bash
python -m pytest tests/ -v
```

**Tests cover:**
- API extraction functionality  
- Data transformation logic  
- Integration between layers  
- Error handling scenarios  

---

## Monitoring

### Airflow Features
- DAG execution history  
- Task duration metrics  
- Log visibility for debugging  
- Retry and alert mechanisms  

### Data Quality Checks
- Schema validation  
- Null value handling  
- Data type consistency  
- Record count verification  

---

## Maintenance

### Common Operations
- Restart services:  
  ```bash
  docker compose restart
  ```
- View logs:  
  ```bash
  docker compose logs -f
  ```
- Update dependencies: Modify `requirements.txt` and rebuild  
- Scale workers: Adjust in `docker-compose.yml`  

### Backup Procedures
- **Database:** PostgreSQL volume backups  
- **DAGs:** Version control in Git  
- **Data:** Regular exports from data lake  

---

## Troubleshooting

### Common Issues
- Scheduler not starting: Check healthchecks in `docker compose`  
- Permission errors: Verify data lake directory permissions  
- API rate limits: Adjust `max_pages` in config  
- Memory issues: Increase Docker resource allocation  

### Debugging Tips
- Check Airflow task logs  
- Verify database connectivity  
- Test API endpoints directly  
- Validate file permissions in volumes  
