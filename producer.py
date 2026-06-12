import argparse
import json
from pathlib import Path

import pyarrow.parquet as pq
from confluent_kafka import Producer


PROJECT_DIR = Path(__file__).resolve().parent
CONFIG_FILE = PROJECT_DIR / "config.json"


def load_config():
    with CONFIG_FILE.open("r", encoding="utf-8") as file:
        return json.load(file)


parser = argparse.ArgumentParser()
parser.add_argument("--file", required=True)
parser.add_argument("--topic", required=True)
args = parser.parse_args()

config = load_config()

# The producer runs on the local machine, so it uses the host-exposed Kafka ports
# from config.json instead of Docker-internal broker names.
producer = Producer({
    "bootstrap.servers": config["local_kafka_bootstrap_servers"],
})

parquet_file = pq.ParquetFile(args.file)

# Read the source Parquet file in small batches so the producer does not need to
# load the full monthly dataset into memory at once.
for batch in parquet_file.iter_batches(batch_size=1000):
    for row in batch.to_pylist():
        producer.produce(
            args.topic,
            value=json.dumps(row, default=str).encode("utf-8")
        )

    # Flush per batch to make progress visible and keep the local producer simple.
    producer.flush()
    
producer.flush()
print(f"Finished sending {args.file} to topic {args.topic}")
