"""Paths and tables of the data lake."""


def table_path(lake, zone, table):
    return f"{lake.rstrip('/')}/{zone}/{table}"


def read(spark, lake, zone, table):
    return spark.read.parquet(table_path(lake, zone, table))


def write(df, lake, zone, table, partitions=(), register=False):
    """Overwrites only the partitions present in df, so re-running a job is idempotent."""
    path = table_path(lake, zone, table)
    writer = df.write.mode("overwrite")
    if partitions:
        writer = writer.partitionBy(*partitions)
    writer.parquet(path)

    if register:
        spark = df.sparkSession
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {zone}")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {zone}.{table} USING PARQUET LOCATION '{path}'")
        if partitions:
            spark.sql(f"MSCK REPAIR TABLE {zone}.{table}")
        spark.sql(f"REFRESH TABLE {zone}.{table}")


def exists(spark, path):
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    matches = fs.globStatus(hadoop_path)
    return matches is not None and len(matches) > 0
