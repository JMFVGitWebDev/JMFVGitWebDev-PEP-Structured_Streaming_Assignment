#First, I must import the necessary items.
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
import json
import os

#Next, I create my SparkSession and set my app name to something relevant to the assignment.
spark = SparkSession.builder.appName("PySparkStructuredStreamingAssignment").getOrCreate()

#Now I must create a StructType schema as specified in the assignment instructions.
schema = StructType([
    StructField("device_id", StringType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("temperature", DoubleType(), True)
])

#Read the directory using .readStream as indicated in the assignment instructions.
readStream_df = (
    spark.readStream
    .format("json")
    .schema(schema)
    .load("C:/Revature/temp_input/")
)

#Select only the 'device_id' and 'temperature' fields from the newly read data, as requested in the assignment instructions.
selectedColumns_df = readStream_df.select("device_id", "temperature")


selectAndFilter_df = (spark.readStream
                .schema(schema)
                .json("C:/Revature/temp_input/")
                .select("device_id", "temperature")
                .filter("temperature > 70"))

query = selectAndFilter_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

query.awaitTermination(120)
query.stop()
