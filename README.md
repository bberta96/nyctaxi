# NYC Taxi Batch Processing Pipeline

This project runs a local batch data pipeline for NYC yellow taxi Parquet files.
It ingests monthly files into Kafka, preprocesses them with Spark, stores cleaned
Delta Lake outputs, aggregates monthly metrics, and sends the aggregate results to
Elasticsearch for Kibana dashboards.

## Architecture

```text
Monthly Parquet files
  -> Python producer
  -> Kafka
  -> Spark preprocessing
  -> cleaned Delta Lake storage and rejected Parquet storage
  -> Spark monthly aggregation
  -> Elasticsearch
  -> Kibana dashboard
```

## Main Components

```text
docker-compose.yaml          Kafka, Spark, Elasticsearch, and Kibana services
config.json                  Shared local pipeline settings
producer.py                  Reads a Parquet file and sends rows to Kafka
run_pipeline.py              Orchestrates monthly ingestion, cleaning, and aggregation
apps/preprocessing.py        Spark job that validates and cleans taxi rows
apps/aggregating_vendor.py   Spark job that creates monthly dashboard metrics
setup_kibana_dashboard.py    Creates the Kibana data view, charts, table, and dashboard
```

## Data Folders

```text
data/                         Input monthly Parquet files, zone lookup CSV, and TLC data dictionary PDF
warehouse/cleaned_delta/       Cleaned monthly Delta Lake table
warehouse/rejected/            Rejected rows with rejection reasons
warehouse/checkpoints/         Spark checkpoint directory
logs/                          Pipeline run logs
pipeline_state/                Processed-month tracking state
spark-ivy/                     Cached Spark package dependencies
img/                           Kibana dashboard screenshots
```

## Setup

Create and activate the virtual environment, then install dependencies:

```powershell
py -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Start the local services:

```powershell
docker compose up -d --scale spark-worker=2
```

Useful local URLs:

```text
Spark master:  http://localhost:8080
Elasticsearch: http://localhost:9200
Kibana:        http://localhost:5601
```

## Running the Pipeline

Monthly Parquet files are not stored in this repository because they are large.
Download the 2026 NYC TLC Yellow Taxi Trip Records from: 
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
The files are listed under the **Trip Record Data Download Links** section.
Place monthly files in `data/` using this filename format:

```text
yellow_tripdata_YYYY-MM.parquet
```

Run the pipeline:

```powershell
python run_pipeline.py
```

Rerun months that were already completed:

```powershell
python run_pipeline.py --force
```

The runner checks that available monthly Parquet files share the same schema. If
a file is missing, the month is marked as `skipped_missing_file` and the pipeline
continues with the next available file.

The TLC field description file is stored at:

```text
data/data_dictionary_trip_records_yellow.pdf
```

It is used as the reference for taxi field meanings, including vendor, rate code,
and payment type values.

## Kibana Dashboard

The pipeline creates the Kibana dashboard automatically after monthly processing
finishes. To refresh only the Kibana objects without rerunning ingestion or Spark,
run:

```powershell
python setup_kibana_dashboard.py
```

Dashboard:

```text
http://localhost:5601/app/dashboards#/view/nyc-taxi-monthly-dashboard
```

The dashboard is generated from code and recreates the data views,
visualizations, and dashboard on each run. All data views use `period_start` as
the time field, so the Kibana time picker can be used to switch between
processed months.

The dashboard includes Vega visualizations for:

```text
Trips by passenger count
Payment type distribution
Trips by pickup hour
Trips by day of week
Total fare revenue by day
Top pickup zones
Top drop-off zones
Records provided by vendor
```

The vendor table shows TLC technology-provider names and the number of records
provided by each vendor.

Dashboard screenshots are stored in `img/`:

```text
passenger_and_payment.png
pickup_and_dropoff.png
revenue.png
trips.png
vendor.png
```

## Configuration

Most local settings live in `config.json`, including:

```text
data and log folders
Kafka bootstrap servers
Kafka topic prefix
Spark package coordinates
Kibana URL
Elasticsearch index name
```

Update `config.json` when changing names, folders, package versions, or local
service endpoints.

## Reliability Notes

The project includes:

```text
monthly processing
schema validation
processed-month tracking
job status logging
missing-file skipping
rejected-row output
stable Elasticsearch document IDs for aggregate rows
```

This is suitable for a local batch processing project. 

## Stopping Services

Stop the containers while keeping volumes:

```powershell
docker compose down
```

Do not use `docker compose down -v` unless you intentionally want to delete
Docker volume data.
