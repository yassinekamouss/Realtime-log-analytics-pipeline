from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import json
import psycopg2

# Configuration propre pour Spark 3.5.0
spark = SparkSession.builder \
    .appName("LogAnalytics") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

# Lecture Kafka
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "logs") \
    .option("startingOffsets", "earliest") \
    .load()

logs = df.selectExpr("CAST(value AS STRING)")

def process(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return

    try:
        conn = psycopg2.connect(
            dbname="analytics",
            user="admin",
            password="admin",
            host="localhost",
            port="5432"
        )
        cur = conn.cursor()
        for row in rows:
            log = json.loads(row.value)
            cur.execute("""
                INSERT INTO logs(endpoint, response_time, status)
                VALUES (%s, %s, %s)
            """, (log["endpoint"], log.get("responseTime", 0), log.get("status", 200)))
        conn.commit()
        cur.close()
        conn.close()
        print(f"Batch {batch_id} inséré avec succès.")
    except Exception as e:
        print(f"Erreur Postgres : {e}")

query = logs.writeStream \
    .foreachBatch(process) \
    .start()

query.awaitTermination()