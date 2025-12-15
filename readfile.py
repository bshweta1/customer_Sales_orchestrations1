import os
import boto3
from pyspark.sql import SparkSession

# --- 1. Environment Setup ---
os.environ['SPARK_HOME'] = 'C:/Users/DELL/spark-3.5.7-bin-hadoop3'
os.environ['JAVA_HOME'] = 'C:/Progra~1/Eclipse Adoptium/jdk-11.0.29.7-hotspot'
os.environ['HADOOP_HOME'] = 'C:/hadoop'
os.environ['PATH'] += ';C:/hadoop/bin'

# Inject AWS + Hadoop packages
S3_PACKAGES = 'org.apache.hadoop:hadoop-aws:3.3.2,com.amazonaws:aws-java-sdk-bundle:1.12.262'
os.environ['PYSPARK_SUBMIT_ARGS'] = f'--packages {S3_PACKAGES} --master local[*] pyspark-shell'

# --- 2. Spark Session ---
BUCKET_NAME = 'customerorderstoredata'
PREFIX = 'Transform_data/fact/'

spark = (
    SparkSession.builder
    .appName("MultiFormatS3Reader")
    .master("local[*]")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.endpoint", "s3.eu-north-1.amazonaws.com")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
    .getOrCreate()
)

# --- 3. Discover files dynamically with boto3 ---
s3_client = boto3.client("s3", region_name="eu-north-1")
response = s3_client.list_objects_v2(Bucket=BUCKET_NAME, Prefix=PREFIX)

key_paths = [obj["Key"] for obj in response.get("Contents", [])]
print("Discovered files:", key_paths)

# --- 4. Read each file separately based on extension ---
dfs = {}
for key in key_paths:
    s3a_path = f"s3a://{BUCKET_NAME}/{key}"
    print(f"Reading {s3a_path} ...")
    if key.endswith(".csv") or key.endswith(".txt"):
        dfs[key] = spark.read.csv(s3a_path, header=True, inferSchema=True)
    elif key.endswith(".json"):
        dfs[key] = spark.read.json(s3a_path)
    elif key.endswith(".parquet"):
        dfs[key] = spark.read.parquet(s3a_path)

# --- 5. Show each DataFrame separately ---
for key, df in dfs.items():
    print(f"\n--- Showing data from {key} ---")
    df.show(2)
