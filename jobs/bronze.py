"""Spark Structured Streaming: copies new Kafka messages into the bronze table, unchanged."""
import time

from pyspark.sql import functions as F

from jobs.common import DATA, STATE, STORAGE, TOPICS, append_table, read_table, spark_session, step, table_exists


def source_stream(spark):
    if STORAGE == "local":
        stream = (spark.readStream.format("text")
                  .option("recursiveFileLookup", "true")
                  .load(str(DATA / "topics")))
        return stream.select(
            F.element_at(F.split(F.input_file_name(), "/"), -2).alias("topic"),
            F.col("value").alias("payload"))
    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", "kafka:19092")
              .option("subscribe", ",".join(TOPICS.values()))
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 100000)
              .load())
    return stream.select("topic", F.col("value").cast("string").alias("payload"))


def kafka_total():
    """How many messages are in Kafka now, to check nothing is left unread."""
    from confluent_kafka import Consumer, TopicPartition
    consumer = Consumer({"bootstrap.servers": "kafka:19092", "group.id": "lag-check"})
    total = 0
    for topic in TOPICS.values():
        for partition in consumer.list_topics(topic, timeout=30).topics[topic].partitions:
            total += consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)[1]
    consumer.close()
    return total


def write_batch(batch, batch_id):
    append_table(batch.withColumn("ingested_at", F.current_timestamp()), "bronze.events")


def main():
    spark = spark_session("bronze")
    with step(spark, "bronze") as counts:
        before = read_table(spark, "bronze.events").count() if table_exists(spark, "bronze.events") else 0
        name = "local" if STORAGE == "local" else "kafka"
        query = (source_stream(spark).writeStream
                 .foreachBatch(write_batch)
                 .option("checkpointLocation", str(STATE / f"bronze_{name}"))
                 .trigger(availableNow=True)
                 .start())
        query.awaitTermination()
        after = read_table(spark, "bronze.events").count()
        counts["rows_out"] = after - before
        counts["rows_in"] = counts["rows_out"]
        if STORAGE == "iceberg":
            lag = max(0, kafka_total() - after)
            print(f"Messages still waiting in Kafka: {lag:,}")
            row = (int(time.time()), lag)
            append_table(spark.createDataFrame([row], "measured_at long, lag long"), "ops.kafka_lag")


if __name__ == "__main__":
    main()
