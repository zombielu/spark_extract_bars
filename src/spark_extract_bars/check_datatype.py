from pyspark.sql import SparkSession

# 创建 SparkSession
spark = SparkSession.builder.appName("CheckParquetPriceType").getOrCreate()

# S3 文件夹路径
s3_folder = "s3://zion2b-data/ES/raw_silver/"

# 列出 S3 上所有 parquet 文件
# 注意：要用 AWS CLI 或 boto3 获取对象列表，PySpark 也可以直接读文件夹，但这里用 boto3 显式列文件
import boto3

s3 = boto3.client("s3")
bucket = "zion2b-data"
prefix = "ES/raw_silver/"

# 获取所有 parquet 文件
files = []
paginator = s3.get_paginator('list_objects_v2')
for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
    for obj in page.get("Contents", []):
        key = obj["Key"]
        if key.endswith(".parquet"):
            files.append(f"s3://{bucket}/{key}")

print(f"Found {len(files)} parquet files.")

# 遍历每个文件，查看 price 列类型
for f in files:
    try:
        df = spark.read.parquet(f)
        price_type = df.schema["price"].dataType
        print(f"{f}: price column type = {price_type}")
    except Exception as e:
        print(f"{f}: ERROR reading file → {e}")
