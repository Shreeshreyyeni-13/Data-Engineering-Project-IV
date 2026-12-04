from pyspark import pipelines as dp


from pyspark.sql.functions import (
    col,
    current_timestamp
)


SOURCE_PATH = "/Volumes/telecom_subscriber_churn/telecom_subscriber_schema/landing/"




def read_csv(file_name):


    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )




def add_bronze_metadata(df):


    return (
        df
        .withColumn(
            "ingestion_timestamp",
            current_timestamp()
        )
        .withColumn(
            "source_file_name",
            col("_metadata.file_path")
        )
    )




@dp.table(name="bronze_plans")
def bronze_plans():


    return add_bronze_metadata(
        read_csv("plans.csv")
    )




@dp.table(name="bronze_subscribers")
def bronze_subscribers():


    return add_bronze_metadata(
        read_csv("subscribers.csv")
    )




@dp.table(name="bronze_usage")
def bronze_usage():


    return add_bronze_metadata(
        read_csv("usage.csv")
    )




@dp.table(name="bronze_tickets")
def bronze_tickets():


    return add_bronze_metadata(
        read_csv("tickets.csv")
    )
