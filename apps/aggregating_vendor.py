import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    count,
    date_format,
    dayofweek,
    hour,
    lit,
    pmod,
    round,
    sum,
    when,
)

parser = argparse.ArgumentParser()
parser.add_argument("--year", required=True)
parser.add_argument("--month", required=True)
parser.add_argument("--zone-lookup-path", default="/opt/spark-data/taxi_zone_lookup.csv")
args = parser.parse_args()

spark = SparkSession.builder \
    .appName(f"TaxiVendorAggregation-{args.year}-{args.month}") \
    .getOrCreate()

input_path = "/opt/spark/warehouse/cleaned_delta"
period_start = f"{args.year}-{args.month}-01T00:00:00.000Z"

# Read the shared cleaned Delta table, then isolate the month requested by the
# pipeline runner. This keeps all months in one lakehouse table.
df = spark.read \
    .format("delta") \
    .load(input_path) \
    .filter((col("year") == args.year) & (col("month") == args.month))

# The lookup file translates taxi location IDs into human-readable zones for
# the pickup and drop-off charts.
zone_lookup_df = spark.read \
    .option("header", True) \
    .csv(args.zone_lookup_path) \
    .select(
        col("LocationID").cast("int").alias("LocationID"),
        col("Borough").alias("borough"),
        col("Zone").alias("zone_name")
    )

# VendorID identifies technology providers from the TLC data dictionary, not
# taxi companies. The output is stored with stable document IDs for safe reruns.
agg_df = df.groupBy("VendorID").agg(
    count("*").alias("record_count"),
).withColumn(
    "vendor_name",
    when(col("VendorID") == 1, "Creative Mobile Technologies, LLC")
    .when(col("VendorID") == 2, "Curb Mobility, LLC")
    .when(col("VendorID") == 6, "Myle Technologies Inc")
    .when(col("VendorID") == 7, "Helix")
    .otherwise("Unknown")
).withColumn("year", lit(args.year)) \
 .withColumn("month", lit(args.month)) \
 .withColumn("period_start", lit(period_start)) \
 .withColumn("document_id", concat_ws("-", lit("vendor"), col("year"), col("month"), col("VendorID")))

agg_df.write \
    .format("org.elasticsearch.spark.sql") \
    .option("es.nodes", "elasticsearch") \
    .option("es.port", "9200") \
    .option("es.nodes.wan.only", "false") \
    .option("es.mapping.id", "document_id") \
    .mode("append") \
    .save("nyc_taxi_vendor_monthly")

# Passenger-count distribution for the monthly bar chart.
passenger_count_df = df \
    .groupBy("passenger_count") \
    .agg(count("*").alias("trip_count")) \
    .withColumn("year", lit(args.year)) \
    .withColumn("month", lit(args.month)) \
    .withColumn("period_start", lit(period_start)) \
    .withColumn(
        "document_id",
        concat_ws("-", lit("passenger"), col("year"), col("month"), col("passenger_count"))
    )

passenger_count_df.write \
    .format("org.elasticsearch.spark.sql") \
    .option("es.nodes", "elasticsearch") \
    .option("es.port", "9200") \
    .option("es.nodes.wan.only", "false") \
    .option("es.mapping.id", "document_id") \
    .mode("append") \
    .save("nyc_taxi_passenger_monthly")

# Payment type distribution, with numeric codes converted to readable labels.
payment_df = df \
    .withColumn(
        "payment_type_label",
        when(col("payment_type") == 0, "Flex Fare")
        .when(col("payment_type") == 1, "Credit card")
        .when(col("payment_type") == 2, "Cash")
        .when(col("payment_type") == 3, "No charge")
        .when(col("payment_type") == 4, "Dispute")
        .when(col("payment_type") == 5, "Unknown")
        .when(col("payment_type") == 6, "Voided trip")
        .otherwise("Other")
    ) \
    .groupBy("payment_type", "payment_type_label") \
    .agg(count("*").alias("trip_count")) \
    .withColumn("year", lit(args.year)) \
    .withColumn("month", lit(args.month)) \
    .withColumn("period_start", lit(period_start)) \
    .withColumn("document_id", concat_ws("-", lit("payment"), col("year"), col("month"), col("payment_type")))

payment_df.write \
    .format("org.elasticsearch.spark.sql") \
    .option("es.nodes", "elasticsearch") \
    .option("es.port", "9200") \
    .option("es.nodes.wan.only", "false") \
    .option("es.mapping.id", "document_id") \
    .mode("append") \
    .save("nyc_taxi_payment_monthly")

# Hourly pickup volume for the trips-by-hour chart.
hour_df = df \
    .withColumn("pickup_hour", hour(col("tpep_pickup_datetime"))) \
    .groupBy("pickup_hour") \
    .agg(count("*").alias("trip_count")) \
    .withColumn("year", lit(args.year)) \
    .withColumn("month", lit(args.month)) \
    .withColumn("period_start", lit(period_start)) \
    .withColumn("document_id", concat_ws("-", lit("hour"), col("year"), col("month"), col("pickup_hour")))

hour_df.write \
    .format("org.elasticsearch.spark.sql") \
    .option("es.nodes", "elasticsearch") \
    .option("es.port", "9200") \
    .option("es.nodes.wan.only", "false") \
    .option("es.mapping.id", "document_id") \
    .mode("append") \
    .save("nyc_taxi_hour_monthly")

# Weekday volume. day_of_week_order keeps the chart in Monday-to-Sunday order.
weekday_df = df \
    .withColumn("day_of_week", date_format(col("tpep_pickup_datetime"), "EEEE")) \
    .withColumn("day_of_week_order", pmod(dayofweek(col("tpep_pickup_datetime")) + lit(5), lit(7)) + lit(1)) \
    .groupBy("day_of_week", "day_of_week_order") \
    .agg(count("*").alias("trip_count")) \
    .withColumn("year", lit(args.year)) \
    .withColumn("month", lit(args.month)) \
    .withColumn("period_start", lit(period_start)) \
    .withColumn("document_id", concat_ws("-", lit("weekday"), col("year"), col("month"), col("day_of_week_order")))

weekday_df.write \
    .format("org.elasticsearch.spark.sql") \
    .option("es.nodes", "elasticsearch") \
    .option("es.port", "9200") \
    .option("es.nodes.wan.only", "false") \
    .option("es.mapping.id", "document_id") \
    .mode("append") \
    .save("nyc_taxi_weekday_monthly")

# Daily revenue trend within the selected month.
daily_revenue_df = df \
    .withColumn("pickup_date", date_format(col("tpep_pickup_datetime"), "yyyy-MM-dd")) \
    .groupBy("pickup_date") \
    .agg(
        count("*").alias("trip_count"),
        round(sum("total_amount"), 2).alias("total_fare_revenue")
    ) \
    .withColumn("year", lit(args.year)) \
    .withColumn("month", lit(args.month)) \
    .withColumn("period_start", lit(period_start)) \
    .withColumn("document_id", concat_ws("-", lit("daily-revenue"), col("year"), col("month"), col("pickup_date")))

daily_revenue_df.write \
    .format("org.elasticsearch.spark.sql") \
    .option("es.nodes", "elasticsearch") \
    .option("es.port", "9200") \
    .option("es.nodes.wan.only", "false") \
    .option("es.mapping.id", "document_id") \
    .mode("append") \
    .save("nyc_taxi_daily_revenue_monthly")

# Top pickup zones enriched with borough and zone names.
pickup_zone_df = df \
    .groupBy("PULocationID") \
    .agg(count("*").alias("trip_count")) \
    .join(zone_lookup_df, col("PULocationID") == col("LocationID"), "left") \
    .drop("LocationID") \
    .withColumn("year", lit(args.year)) \
    .withColumn("month", lit(args.month)) \
    .withColumn("period_start", lit(period_start)) \
    .withColumn("document_id", concat_ws("-", lit("pickup-zone"), col("year"), col("month"), col("PULocationID")))

pickup_zone_df.write \
    .format("org.elasticsearch.spark.sql") \
    .option("es.nodes", "elasticsearch") \
    .option("es.port", "9200") \
    .option("es.nodes.wan.only", "false") \
    .option("es.mapping.id", "document_id") \
    .mode("append") \
    .save("nyc_taxi_pickup_zone_monthly")

# Top drop-off zones enriched with borough and zone names.
dropoff_zone_df = df \
    .groupBy("DOLocationID") \
    .agg(count("*").alias("trip_count")) \
    .join(zone_lookup_df, col("DOLocationID") == col("LocationID"), "left") \
    .drop("LocationID") \
    .withColumn("year", lit(args.year)) \
    .withColumn("month", lit(args.month)) \
    .withColumn("period_start", lit(period_start)) \
    .withColumn("document_id", concat_ws("-", lit("dropoff-zone"), col("year"), col("month"), col("DOLocationID")))

dropoff_zone_df.write \
    .format("org.elasticsearch.spark.sql") \
    .option("es.nodes", "elasticsearch") \
    .option("es.port", "9200") \
    .option("es.nodes.wan.only", "false") \
    .option("es.mapping.id", "document_id") \
    .mode("append") \
    .save("nyc_taxi_dropoff_zone_monthly")

spark.stop()
