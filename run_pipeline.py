import argparse
import http.client
import json
import logging
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq


PROJECT_DIR = Path(__file__).resolve().parent
CONFIG_FILE = PROJECT_DIR / "config.json"


def load_config():
    with CONFIG_FILE.open("r", encoding="utf-8") as file:
        return json.load(file)


CONFIG = load_config()
DATA_DIR = PROJECT_DIR / CONFIG["data_dir"]
STATE_DIR = PROJECT_DIR / CONFIG["state_dir"]
LOG_DIR = PROJECT_DIR / CONFIG["logs_dir"]
PROCESSED_MONTHS_FILE = STATE_DIR / "processed_months.json"

SPARK_KAFKA_PACKAGE = CONFIG["spark_kafka_package"]
DELTA_SPARK_PACKAGE = CONFIG["delta_spark_package"]
ELASTICSEARCH_PACKAGE = CONFIG["elasticsearch_spark_package"]

AGGREGATION_INDICES = [
    CONFIG["elasticsearch_index"],
    CONFIG["elasticsearch_passenger_index"],
    CONFIG["elasticsearch_payment_index"],
    CONFIG["elasticsearch_hour_index"],
    CONFIG["elasticsearch_weekday_index"],
    CONFIG["elasticsearch_daily_revenue_index"],
    CONFIG["elasticsearch_pickup_zone_index"],
    CONFIG["elasticsearch_dropoff_zone_index"],
]

# Fixed contract for the monthly source files. Comparing each file to this
# reference catches unexpected source changes before data reaches Kafka/Spark.
REFERENCE_SCHEMA = {
    "VendorID": "int32",
    "tpep_pickup_datetime": "timestamp[us]",
    "tpep_dropoff_datetime": "timestamp[us]",
    "passenger_count": "int64",
    "trip_distance": "double",
    "RatecodeID": "int64",
    "store_and_fwd_flag": "large_string",
    "PULocationID": "int32",
    "DOLocationID": "int32",
    "payment_type": "int64",
    "fare_amount": "double",
    "extra": "double",
    "mta_tax": "double",
    "tip_amount": "double",
    "tolls_amount": "double",
    "improvement_surcharge": "double",
    "total_amount": "double",
    "congestion_surcharge": "double",
    "Airport_fee": "double",
    "cbd_congestion_fee": "double",
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def load_processed_months():
    # This state file lets reruns skip months that already completed.
    if not PROCESSED_MONTHS_FILE.exists():
        return {}

    with PROCESSED_MONTHS_FILE.open("r", encoding="utf-8") as file:
        return json.load(file)


def save_processed_months(state):
    STATE_DIR.mkdir(exist_ok=True)
    with PROCESSED_MONTHS_FILE.open("w", encoding="utf-8") as file:
        json.dump(state, file, indent=2, sort_keys=True)


def update_month_status(state, month_key, status, **details):
    # Store each pipeline step so a failed month can be inspected or rerun later.
    state[month_key] = {
        **state.get(month_key, {}),
        "status": status,
        "updated_at": utc_now(),
        **details,
    }
    save_processed_months(state)


def discover_monthly_files():
    # File names define the processing month, for example yellow_tripdata_2026-01.parquet.
    pattern = re.compile(CONFIG["input_file_regex"])
    monthly_files = []

    for file_path in sorted(DATA_DIR.glob(CONFIG["input_file_pattern"])):
        match = pattern.match(file_path.name)
        if match:
            year, month = match.groups()
            monthly_files.append((year, month, file_path))

    if not monthly_files:
        raise FileNotFoundError(f"No monthly Parquet files found in {DATA_DIR}")

    return monthly_files


def get_schema(file_path):
    return pq.ParquetFile(file_path).schema_arrow


def normalize_schema(schema):
    return {field.name: str(field.type) for field in schema}


def validate_schemas(monthly_files, state):
    # Missing files are skipped, but schema drift is treated as a hard failure.
    valid_monthly_files = []

    for year, month, file_path in monthly_files:
        month_key = f"{year}-{month}"

        try:
            schema = normalize_schema(get_schema(file_path))
        except FileNotFoundError:
            logging.warning("Skipping %s because the file is missing: %s", month_key, file_path)
            update_month_status(state, month_key, "skipped_missing_file", file=str(file_path))
            continue

        if schema != REFERENCE_SCHEMA:
            missing_columns = sorted(set(REFERENCE_SCHEMA) - set(schema))
            extra_columns = sorted(set(schema) - set(REFERENCE_SCHEMA))
            mismatched_types = {
                column: {
                    "expected": REFERENCE_SCHEMA[column],
                    "actual": schema[column],
                }
                for column in REFERENCE_SCHEMA.keys() & schema.keys()
                if REFERENCE_SCHEMA[column] != schema[column]
            }

            raise ValueError(
                f"Schema mismatch found in {file_path}. "
                f"Missing columns: {missing_columns}. "
                f"Extra columns: {extra_columns}. "
                f"Type mismatches: {mismatched_types}."
            )

        valid_monthly_files.append((year, month, file_path))

    if not valid_monthly_files:
        raise FileNotFoundError("No available monthly Parquet files could be validated.")

    logging.info("All available monthly Parquet files match the reference schema.")
    return valid_monthly_files


def run_command(command, step_name, month_key):
    logging.info("Starting %s for %s", step_name, month_key)
    subprocess.run(command, check=True, cwd=PROJECT_DIR)
    logging.info("Finished %s for %s", step_name, month_key)


def delete_kafka_topic(topic):
    logging.info("Deleting Kafka topic %s before force rerun.", topic)
    subprocess.run([
        "docker",
        "exec",
        "kafka",
        "kafka-topics",
        "--bootstrap-server",
        "kafka:29092",
        "--delete",
        "--if-exists",
        "--topic",
        topic,
    ], check=True, cwd=PROJECT_DIR)

    # Kafka topic deletion is asynchronous, so wait until the broker no longer
    # returns metadata for the topic.
    for _ in range(30):
        result = subprocess.run([
            "docker",
            "exec",
            "kafka",
            "kafka-topics",
            "--bootstrap-server",
            "kafka:29092",
            "--describe",
            "--topic",
            topic,
        ], cwd=PROJECT_DIR, capture_output=True, text=True)

        if result.returncode != 0:
            logging.info("Kafka topic %s was deleted.", topic)
            return

        time.sleep(1)

    logging.warning("Kafka topic %s still exists after waiting for deletion.", topic)


def ensure_kafka_topic(topic):
    # Topics are created per month. Existing topics can be expanded to the
    # configured partition count, but Kafka cannot reduce partitions.
    desired_partitions = CONFIG["kafka_topic_partitions"]
    replication_factor = str(CONFIG["kafka_topic_replication_factor"])

    subprocess.run([
        "docker",
        "exec",
        "kafka",
        "kafka-topics",
        "--bootstrap-server",
        "kafka:29092",
        "--create",
        "--if-not-exists",
        "--topic",
        topic,
        "--partitions",
        str(desired_partitions),
        "--replication-factor",
        replication_factor,
    ], check=True, cwd=PROJECT_DIR)

    describe_result = subprocess.run([
        "docker",
        "exec",
        "kafka",
        "kafka-topics",
        "--bootstrap-server",
        "kafka:29092",
        "--describe",
        "--topic",
        topic,
    ], check=True, cwd=PROJECT_DIR, capture_output=True, text=True)

    partition_match = re.search(r"PartitionCount:\s*(\d+)", describe_result.stdout)
    current_partitions = int(partition_match.group(1)) if partition_match else None

    if current_partitions is None:
        raise RuntimeError(f"Could not determine partition count for topic {topic}.")

    if current_partitions > desired_partitions:
        logging.warning(
            "Topic %s already has %s partitions, which is more than configured %s. Kafka cannot decrease partitions.",
            topic,
            current_partitions,
            desired_partitions,
        )
        return

    if current_partitions == desired_partitions:
        logging.info("Topic %s already has %s partitions.", topic, current_partitions)
        return

    subprocess.run([
        "docker",
        "exec",
        "kafka",
        "kafka-topics",
        "--bootstrap-server",
        "kafka:29092",
        "--alter",
        "--topic",
        topic,
        "--partitions",
        str(desired_partitions),
    ], check=True, cwd=PROJECT_DIR)


def delete_elasticsearch_month(index_name, year, month):
    # Force reruns remove only the requested month from each dashboard index.
    payload = {
        "query": {
            "bool": {
                "filter": [
                    {"term": {"year.keyword": year}},
                    {"term": {"month.keyword": month}},
                ]
            }
        }
    }
    request = urllib.request.Request(
        f"http://localhost:9200/{index_name}/_delete_by_query?conflicts=proceed&refresh=true",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    for attempt in range(1, 31):
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                result = json.loads(response.read().decode("utf-8"))
                logging.info(
                    "Deleted %s documents from %s for %s-%s.",
                    result.get("deleted", 0),
                    index_name,
                    year,
                    month,
                )
                return
        except urllib.error.HTTPError as error:
            if error.code == 404:
                logging.info("Skipping Elasticsearch cleanup for missing index %s.", index_name)
                return
            raise
        except (
            ConnectionResetError,
            http.client.RemoteDisconnected,
            TimeoutError,
            urllib.error.URLError,
        ) as error:
            if attempt == 30:
                raise

            logging.info(
                "Waiting for Elasticsearch before cleaning %s. Attempt %s/30 failed: %s",
                index_name,
                attempt,
                error,
            )
            time.sleep(2)


def cleanup_force_rerun(year, month, topic):
    # Keep force reruns deterministic by removing old Kafka and dashboard output
    # before producing the month again.
    delete_kafka_topic(topic)

    for index_name in AGGREGATION_INDICES:
        delete_elasticsearch_month(index_name, year, month)


def ingest_month(year, month, file_path):
    topic = f"{CONFIG['topic_prefix']}_{year}_{month}"
    month_key = f"{year}-{month}"

    ensure_kafka_topic(topic)

    run_command([
        sys.executable,
        "producer.py",
        "--file",
        str(file_path),
        "--topic",
        topic,
    ], "ingestion", month_key)

    return topic


def preprocess_month(year, month, topic):
    month_key = f"{year}-{month}"

    # Delta configs enable the cleaned lakehouse table written by preprocessing.
    run_command([
        "docker",
        "exec",
        "spark-master",
        "/opt/spark/bin/spark-submit",
        "--master",
        CONFIG["spark_master"],
        "--conf",
        f"spark.jars.ivy={CONFIG['spark_ivy_dir']}",
        "--conf",
        "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
        "--conf",
        "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "--packages",
        f"{SPARK_KAFKA_PACKAGE},{DELTA_SPARK_PACKAGE}",
        "/opt/spark-apps/preprocessing.py",
        "--topic",
        topic,
        "--year",
        year,
        "--month",
        month,
    ], "preprocessing", month_key)


def aggregate_month(year, month):
    month_key = f"{year}-{month}"

    # Aggregation also needs Delta support because it reads the cleaned table.
    run_command([
        "docker",
        "exec",
        "spark-master",
        "/opt/spark/bin/spark-submit",
        "--master",
        CONFIG["spark_master"],
        "--conf",
        f"spark.jars.ivy={CONFIG['spark_ivy_dir']}",
        "--conf",
        "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
        "--conf",
        "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "--packages",
        f"{ELASTICSEARCH_PACKAGE},{DELTA_SPARK_PACKAGE}",
        "/opt/spark-apps/aggregating_vendor.py",
        "--year",
        year,
        "--month",
        month,
        "--zone-lookup-path",
        CONFIG["spark_zone_lookup_path"],
    ], "aggregation", month_key)


def setup_kibana_dashboard():
    run_command([
        sys.executable,
        "setup_kibana_dashboard.py",
    ], "kibana dashboard setup", "all")


def configure_logging():
    LOG_DIR.mkdir(exist_ok=True)
    log_file = LOG_DIR / f"pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.FileHandler(log_file, encoding="utf-8"),
            logging.StreamHandler(),
        ],
    )

    logging.info("Writing pipeline log to %s", log_file)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true", help="Reprocess months marked complete.")
    args = parser.parse_args()

    configure_logging()

    state = load_processed_months()
    monthly_files = discover_monthly_files()
    monthly_files = validate_schemas(monthly_files, state)

    for year, month, file_path in monthly_files:
        month_key = f"{year}-{month}"

        # Normal runs are incremental. Use --force when a completed month should
        # be rebuilt from Kafka through Kibana.
        if state.get(month_key, {}).get("status") == "complete" and not args.force:
            logging.info("Skipping %s because it is already complete.", month_key)
            continue

        try:
            if not file_path.exists():
                raise FileNotFoundError(file_path)

            topic = f"{CONFIG['topic_prefix']}_{year}_{month}"

            update_month_status(state, month_key, "running", file=str(file_path))

            if args.force:
                cleanup_force_rerun(year, month, topic)
                update_month_status(state, month_key, "cleaned_for_rerun", file=str(file_path), topic=topic)

            topic = ingest_month(year, month, file_path)
            update_month_status(state, month_key, "ingested", file=str(file_path), topic=topic)

            preprocess_month(year, month, topic)
            update_month_status(state, month_key, "preprocessed", file=str(file_path), topic=topic)

            aggregate_month(year, month)
            update_month_status(state, month_key, "complete", file=str(file_path), topic=topic)
        except FileNotFoundError as exc:
            logging.warning("Skipping %s because the file is missing: %s", month_key, exc)
            update_month_status(state, month_key, "skipped_missing_file", file=str(file_path), error=str(exc))
            continue
        except Exception as exc:
            logging.exception("Pipeline failed for %s", month_key)
            update_month_status(state, month_key, "failed", file=str(file_path), error=str(exc))
            raise

    setup_kibana_dashboard()
    logging.info("Monthly ingestion, preprocessing, aggregation, and dashboard setup finished.")


if __name__ == "__main__":
    main()
