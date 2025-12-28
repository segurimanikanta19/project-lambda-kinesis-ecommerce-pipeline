import sys
import traceback

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    to_timestamp,
    year,
    month,
    dayofmonth,
    row_number,
    trim,
    when,
    array,
    array_remove,
    size,
    explode,
    current_date,
    coalesce
)
from pyspark.sql.window import Window


RAW_BUCKET = "megazone-clickstream-raw-demo"
PROCESSED_BUCKET = "megazone-clickstream-processed-demo"

RAW_PATH = f"s3://{RAW_BUCKET}/"
PROCESSED_PATH = f"s3://{PROCESSED_BUCKET}/"
QUARANTINE_PATH = f"s3://{PROCESSED_BUCKET}/quarantine/clickstream/"

PRODUCT_EVENTS = ["add_to_cart", "purchase", "view_item"]


def read_raw_data(glue_context):
    dynamic_frame = glue_context.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={
            "paths": [RAW_PATH],
            "recurse": True
        },
        format="json",
        transformation_ctx="raw_data"  # REQUIRED for Glue bookmarks
    )
    return dynamic_frame.toDF()

def transform_and_deduplicate(df):
    # Normalize timestamp
    df = df.withColumn(
        "event_time",
        to_timestamp(col("event_time"))
    )
    window_spec = (
        Window
        .partitionBy("event_id")
        .orderBy(col("event_time").desc())
    )

    df = (
        df
        .withColumn("rn", row_number().over(window_spec))
        .filter(col("rn") == 1)
        .drop("rn")
    )

    df = (
        df
        .withColumn("year", year(col("event_time")))
        .withColumn("month", month(col("event_time")))
        .withColumn("day", dayofmonth(col("event_time")))
    )

    return df




def apply_data_quality_checks(df):

    df = (
        df
        .withColumn("user_id", col("user.user_id"))
        .withColumn("product_id", col("product.product_id"))
    )

    product_missing = (
        col("event_type").isin(PRODUCT_EVENTS) &
        col("product_id").isNull()
    )

    df = df.withColumn(
        "dq_error_reason",
        array_remove(array(
            when(col("event_id").isNull(), "missing_event_id"),
            when(col("event_time").isNull(), "missing_or_invalid_event_time"),
            when(col("event_type").isNull(), "missing_event_type"),
            when(col("user_id").isNull(), "missing_user_id"),
            when(product_missing, "missing_product_id_for_product_event")
        ), None)
    )

    df = df.withColumn(
        "dq_error_reason",
        coalesce(col("dq_error_reason"), array())
    )

    df = df.withColumn(
        "dq_is_valid",
        size(col("dq_error_reason")) == 0
    )

    good_df = df.filter(col("dq_is_valid") == True).drop("dq_is_valid")
    bad_df = df.filter(col("dq_is_valid") == False)

    return good_df, bad_df




def write_processed_data(df):
    (
        df.write
        .mode("append")
        .partitionBy("year", "month", "day")
        .parquet(PROCESSED_PATH)
    )


def main():
    args = getResolvedOptions(sys.argv, ["JOB_NAME"])

    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session

    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    try:
        print("INFO: Reading raw data...")
        raw_df = read_raw_data(glue_context)

        if raw_df.rdd.isEmpty():
            print("INFO: No new raw files to process. Job exiting.")
            return

        print("INFO: Transforming and deduplicating data...")
        processed_df = transform_and_deduplicate(raw_df)

        print("INFO: Applying data quality checks...")
        good_df, bad_df = apply_data_quality_checks(processed_df)
        total_cnt = processed_df.count()
        good_cnt = good_df.count()
        bad_cnt = bad_df.count()
        print(f"[DQ] total={total_cnt}, good={good_cnt}, bad={bad_cnt}")
        if bad_cnt > 0:
            error_stats = (
                bad_df
                .select(explode("dq_error_reason").alias("reason"))
                .groupBy("reason")
                .count()
                .orderBy(col("count").desc())
                .collect()
            )
            for r in error_stats:
                print(f"[DQ] reason={r['reason']}, count={r['count']}")

            print("INFO: Writing quarantined records...")
            (
                bad_df
                .withColumn("quarantine_date", current_date())
                .write
                .mode("append")
                .partitionBy("quarantine_date")
                .json(QUARANTINE_PATH)
            )
        if good_cnt == 0:
            print("INFO: No valid records after DQ checks. Nothing to write.")
            return

        print("INFO: Writing processed Parquet data...")
        write_processed_data(good_df)

        print("INFO: Glue job completed successfully.")

    except Exception as e:
        print("ERROR: Glue job failed.")
        print(str(e))
        traceback.print_exc()
        raise

    finally:
        print("INFO: Committing Glue job state.")
        job.commit()


if __name__ == "__main__":
    main()
