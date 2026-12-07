"""Used only while building the Docker image."""
from pyspark.sql import SparkSession

from jobs.common import PACKAGES

(SparkSession.builder.master("local[1]")
 .config("spark.jars.packages", PACKAGES)
 .config("spark.jars.ivy", "/opt/ivy")
 .getOrCreate()
 .stop())
