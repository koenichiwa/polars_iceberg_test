import polars as pl
from pyspark.sql import SparkSession
from pyiceberg.catalog import load_catalog
from pyspark.sql.types import StructType, StructField, LongType


ICEBERG_SCHEMA = StructType(
    [
        StructField("a", LongType(), False),
    ]
)

ROW_COUNT = 100

CHUNK_SIZE = ROW_COUNT // 5

def create_table() -> None:
    # Initialize SparkSession. Inside the container, this will automatically load
    # the pre-configured spark-defaults.conf for REST catalog and MinIO.
    spark = SparkSession.builder.getOrCreate()

    # Reset any existing namespace/table for a clean, deterministic run
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.polars")
    spark.sql("DROP TABLE IF EXISTS demo.polars.test_table")

    # Create the table with NOT NULL constraints on identifier columns
    spark.sql("""
    CREATE TABLE demo.polars.test_table (
        a bigint NOT NULL
    ) USING iceberg
    """)

    # Set identifiers
    spark.sql("ALTER TABLE demo.polars.test_table SET IDENTIFIER FIELDS a")

    # Set write sort order
    spark.sql("ALTER TABLE demo.polars.test_table WRITE ORDERED BY a")


def merge_into_table(data: pl.DataFrame) -> None:
    # Get active SparkSession
    spark = SparkSession.builder.getOrCreate()

    spark_df = spark.createDataFrame(data.to_dicts(), schema=ICEBERG_SCHEMA)

    # Register as temporary view
    spark_df.createOrReplaceTempView("temp_updates")

    # Perform MERGE INTO to insert or update rows based on identifier columns (a, b)
    spark.sql("""
    MERGE INTO demo.polars.test_table t
    USING temp_updates s
    ON t.a = s.a
    WHEN NOT MATCHED THEN INSERT (a) VALUES (s.a)
    """)


def populate_table() -> None:
    lf_sample = pl.LazyFrame(pl.int_range(0, ROW_COUNT, eager=True).shuffle().alias("a"))

    dfs = lf_sample.collect_batches(chunk_size=CHUNK_SIZE)
    for df in dfs:
        merge_into_table(df)


def fetch_data() -> pl.LazyFrame:
    # Connect to the Iceberg REST Catalog via PyIceberg
    with load_catalog(
        "demo",
        **{
            "type": "rest",
            "uri": "http://rest:8181",
            "s3.endpoint": "http://minio:9000",
            "s3.access-key-id": "admin",
            "s3.secret-access-key": "password",
            "s3.region": "us-east-1",
        },
    ) as catalog:
        # Load the Iceberg table
        table = catalog.load_table("polars.test_table")

        # Configure storage options for the native Polars reader to connect to MinIO correctly
        storage_options = {
            "aws_access_key_id": "admin",
            "aws_secret_access_key": "password",
            "aws_region": "us-east-1",
            "endpoint_url": "http://minio:9000",
            "force_path_style": "true",
        }

        # Lazily scan it using Polars with the storage_options provided
        return pl.scan_iceberg(table, storage_options=storage_options)


def main():
    create_table()
    populate_table()

    lf_actual = fetch_data()

    df_actual = lf_actual.collect()

    print(f"Dataframe is sorted: {df_actual.is_sorted('a')}") # Fails

    dfs = df_actual.iter_slices(n_rows=CHUNK_SIZE)

    for df in dfs:
        print(f"Batch is sorted: {df.is_sorted('a')}") # Passes

    pl.Config.set_tbl_rows(ROW_COUNT)
    print(df_actual)


if __name__ == "__main__":
    main()
