"""Creates the storage bucket, Kafka topics and table namespaces. Safe to run again."""
from jobs.common import BUCKET, DATA, STATE, STORAGE, TOPICS, spark_session, step


def create_bucket():
    import boto3
    s3 = boto3.client("s3", endpoint_url="http://s3:8333")
    names = [bucket["Name"] for bucket in s3.list_buckets().get("Buckets", [])]
    if BUCKET not in names:
        s3.create_bucket(Bucket=BUCKET)


def create_topics():
    from confluent_kafka.admin import AdminClient, NewTopic
    admin = AdminClient({"bootstrap.servers": "kafka:19092"})
    existing = admin.list_topics(timeout=30).topics
    new = [NewTopic(name, num_partitions=3, replication_factor=1)
           for name in TOPICS.values() if name not in existing]
    if new:
        for future in admin.create_topics(new).values():
            future.result()


def main():
    DATA.mkdir(parents=True, exist_ok=True)
    STATE.mkdir(parents=True, exist_ok=True)
    if STORAGE == "iceberg":
        create_bucket()
        create_topics()
    spark = spark_session("setup")
    with step(spark, "setup"):
        if STORAGE == "iceberg":
            for namespace in ["bronze", "silver", "gold", "ops"]:
                spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{namespace}")


if __name__ == "__main__":
    main()
