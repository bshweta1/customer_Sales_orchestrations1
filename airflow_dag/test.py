import os
from pathlib import Path
from dotenv import load_dotenv
from pyspark.sql import SparkSession

# Automatically detect project root
project_root = Path(__file__).resolve().parents[0]  # Adjust if needed
dotenv_path = project_root / ".env"

# Load .env if running locally
if dotenv_path.exists():
    load_dotenv(dotenv_path)
    print(f"Loaded environment variables from {dotenv_path}")

# Fetch AWS credentials
aws_key = os.getenv("AWS_ACCESS_KEY_ID")
aws_secret = os.getenv("AWS_SECRET_ACCESS_KEY")
aws_region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

if not aws_key or not aws_secret:
    raise ValueError(
        "AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set either in environment variables or in .env file"
    )

# Set Spark local directory based on environment
spark_tmp = "/tmp/spark_tmp" if os.name != "nt" else "E:/spark_tmp"
os.makedirs(spark_tmp, exist_ok=True)

# Initialize Spark session
spark = SparkSession.builder \
    .appName("S3Test") \
    .master("local[*]") \
    .config("spark.hadoop.fs.s3a.access.key", aws_key) \
    .config("spark.hadoop.fs.s3a.secret.key", aws_secret) \
    .config("spark.hadoop.fs.s3a.endpoint", f"s3.{aws_region}.amazonaws.com") \
    .config("spark.local.dir", spark_tmp) \
    .getOrCreate()

print("Spark session initialized successfully")
spark.stop()
