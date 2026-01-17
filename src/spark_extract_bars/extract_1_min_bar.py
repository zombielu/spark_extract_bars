from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("TickTo1MinBar") \
    .getOrCreate()

# 读取文件夹下的所有 parquet
df = spark.read.parquet("s3://zion2b-data/ES/raw_silver/")
df = df.select(["ts_event", "price", "size"])

# 处理 price 列
df = df.withColumn("price", (F.col("price") / 10000000).cast("bigint"))

# ts_event 转换为 timestamp
# 原始 ts_event 是 ISO 格式带 Z，Spark 可以直接解析
df = df.withColumn("ts_event", F.col("ts_event").cast("timestamp"))

# 生成 1 分钟的时间戳 key
# 方法：truncate 到分钟
df = df.withColumn("ts_min", F.date_format(F.col("ts_event"), "yyyy-MM-dd HH:mm:00"))

# 聚合生成 OHLCV

# 首先定义 window 用于 first/last
window_spec = Window.partitionBy("ts_min").orderBy("ts_event")

df = df.withColumn("open", F.first("price").over(window_spec)) \
       .withColumn("close", F.last("price").over(window_spec))

df_agg = df.groupBy("ts_min").agg(
    F.first("open").alias("open"),
    F.max("price").alias("high"),
    F.min("price").alias("low"),
    F.last("close").alias("close"),
    F.sum("size").alias("volume")
).orderBy("ts_min")

# 增加 year, month, day
df_agg = df_agg.withColumn("ts_timestamp", F.col("ts_min").cast("timestamp")) \
    .withColumn("year", F.year(F.col("ts_timestamp"))) \
    .withColumn("month", F.month(F.col("ts_timestamp"))) \
    .withColumn("day", F.dayofmonth(F.col("ts_timestamp"))) \
    .drop("ts_timestamp")

df_agg = df_agg.withColumnRenamed('ts_min', 't')

df_agg.show()

output_base_dir = "s3://zion2b-data/ES/bar/regular/1_min/"
df_agg.write.partitionBy("year", "month", "day").mode("overwrite").parquet(output_base_dir)