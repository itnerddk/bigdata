from pyspark.sql import SparkSession


def session(app, hive=False, shuffle_partitions=None, whole_stage_codegen=True):
    builder = (
        SparkSession.builder.appName(app)
        .config("spark.sql.session.timeZone", "UTC")  # standardize.py depends on it
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Closing an HDFS file waits for the NameNode to confirm the block, and the client
        # first retries after 400 ms. A stream job closes several checkpoint files per batch,
        # so that default alone added 1-2 s per micro-batch (measured, see PROGRESS.md).
        .config("spark.hadoop.dfs.client.block.write.locateFollowingBlock.initial.delay.ms", "20")
    )
    if shuffle_partitions:
        # For a stateful query this is fixed by the first checkpoint and can't be changed later.
        builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    if not whole_stage_codegen:
        builder = builder.config("spark.sql.codegen.wholeStage", "false")
    if hive:
        builder = builder.enableHiveSupport()
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
