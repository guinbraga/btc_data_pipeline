import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json,
    col,
    window,
    stddev,
    avg,
    count,
    sum,
    min,
    max,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
)
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
import pandas as pd

# 1. Initialize the Spark Session
# We configure it to run locally utilizing all available CPU cores
spark = (
    SparkSession.builder.appName("RealTimeCryptoVolatility")
    .master("local[*]")
    .getOrCreate()
)

# Suppress overly verbose Spark logging in the terminal
spark.sparkContext.setLogLevel("WARN")

# 2. Define the Schema
# Spark needs to know the exact structure of the JSON payload we sent from Phase 1
schema = StructType(
    [
        StructField("timestamp", TimestampType(), True),
        StructField("symbol", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("volume", DoubleType(), True),
    ]
)

# 3. Read the Stream from Kafka
# We connect to the local Docker broker and subscribe to our topic
raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "crypto-trades")
    .option("startingOffsets", "latest")
    .load()
)

# 4. Parse the Data
# Kafka stores the payload as binary in a column called "value". We cast it to string and parse the JSON.
parsed_stream = raw_stream.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# 5. Process and Aggregate (The Brains)
# We group the data into 1-minute tumbling windows based on the trade timestamp.
# Then, we calculate the standard deviation of the price (volatility) and the average price.
volatility_stream = (
    parsed_stream.withWatermark("timestamp", "1 minute")
    .groupBy(window(col("timestamp"), "1 minute"), col("symbol"))
    .agg(
        stddev("price").alias("price_volatility"),
        avg("price").alias("avg_price"),
        count("price").alias("total_trades"),
        max("price").alias("max_price"),
        min("price").alias("min_price"),
        sum("volume").alias("total_volume"),
    )
)

load_dotenv()

# Fetch variables, providing defaults where appropriate
INFLUXDB_URL = os.getenv("INFLUXDB_URL", "http://localhost:8086")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG", "crypto_org")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET", "volatility_bucket")
if not INFLUXDB_TOKEN:
    raise ValueError(
        "CRITICAL: INFLUXDB_TOKEN environment variable is missing. Check your .env file."
    )


def write_to_influxdb(df, epoch_id):
    """
    This function processes each micro-batch (each 1-minute window of data).
    """
    # Convert the Spark DataFrame to a Pandas DataFrame for easier iteration.
    # (For massive scale, we would use mapPartitions, but for 1-min windows, Pandas is highly efficient).
    pdf = df.toPandas()

    if pdf.empty:
        return

    # Open connection to InfluxDB
    client = InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)
    write_api = client.write_api(write_options=SYNCHRONOUS)
    points = []

    for index, row in pdf.iterrows():
        # Spark's 'window' column is a struct. We extract the end time to use as the timestamp.
        window_end = row["window"]["end"]

        # Construct the data point for InfluxDB
        point = (
            Point("market_data")
            .tag("symbol", row["symbol"])
            .field(
                "price_volatility",
                float(
                    row["price_volatility"]
                    if pd.notnull(row["price_volatility"])
                    else 0.0
                ),
            )
            .field("avg_price", float(row["avg_price"]))
            .field("min_price", float(row["min_price"]))
            .field("max_price", float(row["max_price"]))
            .field("total_trades", int(row["total_trades"]))
            .field("total_volume", float(row["total_volume"]))
            .time(window_end)
        )

        points.append(point)

    # Write the batch to the database
    write_api.write(bucket=INFLUXDB_BUCKET, org=INFLUXDB_ORG, record=points)
    client.close()

    print(
        f"Successfully wrote Batch {epoch_id} to InfluxDB with {len(points)} records."
    )


query = (
    volatility_stream.writeStream.outputMode("update")
    .foreachBatch(write_to_influxdb)
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
