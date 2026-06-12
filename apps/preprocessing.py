import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit, when
from pyspark.sql.types import *

parser = argparse.ArgumentParser()
parser.add_argument("--topic", required=True)
parser.add_argument("--year", required=True)
parser.add_argument("--month", required=True)
args = parser.parse_args()

spark = SparkSession.builder \
    .appName(f"TaxiPreprocessing-{args.year}-{args.month}") \
    .getOrCreate()

spark.sparkContext.setCheckpointDir(
    f"/opt/spark/warehouse/checkpoints/preprocessing/year={args.year}/month={args.month}"
)

# Expected Kafka message structure. The producer sends one taxi trip as JSON,
# and Spark uses this schema to turn the JSON value back into typed columns.
schema = StructType([
    StructField("VendorID", IntegerType(), True),
    StructField("tpep_pickup_datetime", TimestampType(), True),
    StructField("tpep_dropoff_datetime", TimestampType(), True),
    StructField("passenger_count", LongType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("RatecodeID", LongType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("PULocationID", IntegerType(), True),
    StructField("DOLocationID", IntegerType(), True),
    StructField("payment_type", LongType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("extra", DoubleType(), True),
    StructField("mta_tax", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("tolls_amount", DoubleType(), True),
    StructField("improvement_surcharge", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("congestion_surcharge", DoubleType(), True),
    StructField("Airport_fee", DoubleType(), True),
    StructField("cbd_congestion_fee", DoubleType(), True),
])

raw_df = spark.read \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092,kafka2:29092,kafka3:29092") \
    .option("subscribe", args.topic) \
    .option("startingOffsets", "earliest") \
    .load()

# Kafka stores payloads as bytes. Cast the value to text, parse the JSON, and
# flatten the nested "data" struct into normal DataFrame columns.
df = raw_df.selectExpr("CAST(value AS STRING) as json_value") \
    .select(from_json(col("json_value"), schema).alias("data")) \
    .select("data.*")

# Each invalid row receives one rejection reason. These rows are saved separately
# so they can be reviewed without blocking the valid data flow.
rejection_reason = when(
    col("tpep_pickup_datetime").isNull(),
    "missing_pickup_datetime"
).when(
    col("tpep_dropoff_datetime").isNull(),
    "missing_dropoff_datetime"
).when(
    col("trip_distance") < 0,
    "negative_trip_distance"
).when(
    col("fare_amount") < 0,
    "negative_fare_amount"
).when(
    col("total_amount") < 0,
    "negative_total_amount"
).when(
    col("passenger_count") < 0,
    "negative_passenger_count"
).when(
    col("tpep_dropoff_datetime") < col("tpep_pickup_datetime"),
    "dropoff_before_pickup"
).when(
    ~col("RatecodeID").isin(1, 2, 3, 4, 5, 6, 99),
    "invalid_rate_code"
).when(
    ~col("payment_type").isin(0, 1, 2, 3, 4, 5, 6),
    "invalid_payment_type"
).when(
    ~col("VendorID").isin(1, 2, 6, 7),
    "invalid_vendor_id"
)

rejected_df = df.withColumn("rejection_reason", rejection_reason) \
    .filter(col("rejection_reason").isNotNull())

valid_df = df.filter(rejection_reason.isNull())

# Fill business-friendly defaults after invalid values have been rejected.
# Unknown code values use the data dictionary categories where available.
clean_df = valid_df \
    .dropDuplicates() \
    .fillna({
        "passenger_count": 0,
        "trip_distance": 0.0,
        "RatecodeID": 99,
        "store_and_fwd_flag": "N",
        "payment_type": 5,
        "fare_amount": 0.0,
        "extra": 0.0,
        "mta_tax": 0.0,
        "tip_amount": 0.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 0.0,
        "total_amount": 0.0,
        "congestion_surcharge": 0.0,
        "Airport_fee": 0.0,
        "cbd_congestion_fee": 0.0,
    }) \
    .withColumn("year", lit(args.year)) \
    .withColumn("month", lit(args.month))

output_path = "/opt/spark/warehouse/cleaned_delta"
rejected_path = f"/opt/spark/warehouse/rejected/year={args.year}/month={args.month}"

# The counts make every run easier to audit from the Spark logs.
raw_count = df.count()
rejected_count = rejected_df.count()
clean_count = clean_df.count()

print(f"Raw rows: {raw_count}")
print(f"Rejected rows: {rejected_count}")
print(f"Clean rows: {clean_count}")

rejected_df.write \
    .mode("overwrite") \
    .parquet(rejected_path)

# Store clean records in one partitioned Delta table. replaceWhere overwrites
# only the current year/month partition during reruns.
clean_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("replaceWhere", f"year = '{args.year}' AND month = '{args.month}'") \
    .partitionBy("year", "month") \
    .save(output_path)
    
spark.stop()
