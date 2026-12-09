"""
Spark Structured Streaming job:  Kafka  ->  Phase 1 ML pipeline  ->  MongoDB

1. readStream from the Kafka topic (one JSON transaction per message)
2. parse the JSON with the same schema the model was trained on
3. every micro-batch (foreachBatch):
     - score it with the saved PipelineModel (SQL features -> VectorAssembler -> GBT)
     - add fraud probability, risk level and the corrective action
     - write the results to MongoDB (predictions + alerts collections)
"""
import os
import time
from datetime import datetime, timezone

from pymongo import MongoClient
from pymongo.errors import BulkWriteError
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, LongType, IntegerType, DoubleType, StringType)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "fraud_db")
MODEL_PATH = os.getenv("MODEL_PATH", "/app/models/fraud_pipeline_best")
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints/fraud_stream")
TRIGGER = os.getenv("TRIGGER_INTERVAL", "2 seconds")
BLOCK_THRESHOLD = float(os.getenv("BLOCK_THRESHOLD", "0.9"))    # high risk  -> block card
REVIEW_THRESHOLD = float(os.getenv("REVIEW_THRESHOLD", "0.5"))  # medium     -> step-up auth (OTP)
SPARK_KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"

# same 17 raw columns as the Phase 1 dataset (timestamp arrives as text)
TXN_SCHEMA = StructType([
    StructField("transaction_id", LongType()),     StructField("customer_id", IntegerType()),
    StructField("merchant_id", IntegerType()),     StructField("timestamp", StringType()),
    StructField("amount", DoubleType()),           StructField("merchant_category", StringType()),
    StructField("channel", StringType()),          StructField("device_type", StringType()),
    StructField("merchant_country", StringType()), StructField("account_age_days", IntegerType()),
    StructField("customer_age", IntegerType()),    StructField("is_new_device", IntegerType()),
    StructField("txn_count_24h", IntegerType()),   StructField("failed_attempts_1h", IntegerType()),
    StructField("avg_amount_30d", DoubleType()),   StructField("distance_from_home_km", DoubleType()),
    StructField("is_fraud", IntegerType()),
    # not used by the model, kept for the dashboard
    StructField("scenario", StringType()),         StructField("produced_at", StringType()),
])
RAW_COLS = [f.name for f in TXN_SCHEMA.fields][:17]


def build_spark():
    return (SparkSession.builder.appName("FraudDetectionStreaming")
            .config("spark.jars.packages", SPARK_KAFKA_PKG)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")      # small micro-batches -> few partitions
            .getOrCreate())


def parse_kafka(df):
    """Kafka value (bytes) -> typed transaction columns."""
    return (df.select(F.col("timestamp").alias("kafka_ts"),
                      F.from_json(F.col("value").cast("string"), TXN_SCHEMA).alias("t"))
              .select("kafka_ts", "t.*")
              .withColumn("timestamp", F.to_timestamp("timestamp")))


def score(batch_df, model):
    """Apply the saved Phase 1 pipeline and derive risk level + corrective action."""
    # the pipeline's SQL stage keeps only the raw columns -> score them, then join back the extras
    extras = batch_df.select("transaction_id", "kafka_ts", "scenario", "produced_at")
    scored = (model.transform(batch_df.select(*RAW_COLS))
              .withColumn("fraud_probability", F.round(vector_to_array("probability")[1], 4))
              .select(*RAW_COLS, "hour", "is_foreign", "is_night", "amount_to_avg_ratio",
                      "fraud_probability", F.col("prediction").cast("int").alias("prediction")))
    p = F.col("fraud_probability")
    return (scored.join(extras, "transaction_id", "left")
            .withColumn("risk_level", F.when(p >= BLOCK_THRESHOLD, "HIGH")
                                       .when(p >= REVIEW_THRESHOLD, "MEDIUM").otherwise("LOW"))
            .withColumn("action", F.when(p >= BLOCK_THRESHOLD, "BLOCK & call customer")
                                   .when(p >= REVIEW_THRESHOLD, "Step-up auth (OTP)")
                                   .otherwise("Approve")))


def to_documents(pdf, batch_id):
    now = datetime.now(timezone.utc)
    docs = []
    for rec in pdf.to_dict("records"):
        doc = {k: (None if v != v else v) for k, v in rec.items()}          # NaN -> None
        doc["event_time"] = doc.pop("timestamp").to_pydatetime() if doc.get("timestamp") is not None else None
        kts = doc.pop("kafka_ts", None)
        doc["kafka_ts"] = kts.to_pydatetime() if kts is not None else None
        produced = doc.pop("produced_at", None)
        doc["produced_at"] = datetime.fromisoformat(produced) if produced else None
        doc["processed_at"] = now
        doc["latency_ms"] = (int((now - doc["produced_at"]).total_seconds() * 1000)
                             if doc["produced_at"] else None)
        doc["batch_id"] = int(batch_id)
        doc["_id"] = int(doc["transaction_id"])                           # idempotent re-writes
        docs.append(doc)
    return docs


def insert(collection, docs):
    """Insert, skipping rows already stored (a micro-batch can be replayed after a restart)."""
    if not docs:
        return
    try:
        collection.insert_many(docs, ordered=False)
    except BulkWriteError as e:
        if any(err.get("code") != 11000 for err in e.details.get("writeErrors", [])):
            raise                                   # 11000 = duplicate _id -> safe to ignore


def make_writer(model, db):
    predictions, alerts, batches = db["predictions"], db["alerts"], db["batch_stats"]

    def write_batch(batch_df, batch_id):
        t0 = time.time()
        batch_df = batch_df.persist()
        n = batch_df.count()
        if n == 0:
            batch_df.unpersist()
            return
        pdf = score(batch_df, model).toPandas()
        docs = to_documents(pdf, batch_id)
        insert(predictions, docs)
        flagged = [d for d in docs if d["risk_level"] != "LOW"]
        insert(alerts, flagged)
        batches.insert_one({"batch_id": int(batch_id), "rows": n, "flagged": len(flagged),
                            "seconds": round(time.time() - t0, 3), "at": datetime.now(timezone.utc)})
        batch_df.unpersist()
        print(f"batch {batch_id:>5}: {n:>4} txns | {len(flagged):>3} flagged | "
              f"{sum(d['risk_level'] == 'HIGH' for d in docs):>3} blocked | {time.time() - t0:.2f}s", flush=True)

    return write_batch


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    model = PipelineModel.load(MODEL_PATH)
    print(f"Loaded model from {MODEL_PATH}: {[type(s).__name__ for s in model.stages]}", flush=True)

    db = MongoClient(MONGO_URI)[MONGO_DB]
    db["predictions"].create_index("processed_at")
    db["alerts"].create_index("processed_at")

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
              .option("subscribe", TOPIC)
              .option("startingOffsets", "latest")
              .option("maxOffsetsPerTrigger", 5000)          # back-pressure: cap rows per micro-batch
              .option("failOnDataLoss", "false")
              .load())

    query = (parse_kafka(stream).writeStream
             .foreachBatch(make_writer(model, db))
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER)
             .start())
    print(f"Streaming from Kafka topic '{TOPIC}' -> MongoDB '{MONGO_DB}' every {TRIGGER}", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
