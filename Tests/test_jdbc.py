import os
import sys
from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()
os.environ["PYSPARK_PYTHON"] = sys.executable

spark = SparkSession.builder \
    .appName("JdbcTest") \
    .master("local[*]") \
    .config("spark.driver.extraClassPath", os.getenv("POSTGRES_JDBC_JAR")) \
    .getOrCreate()

url = f"jdbc:postgresql://{os.getenv('POSTGRES_HOST')}:{os.getenv('POSTGRES_PORT')}/{os.getenv('POSTGRES_DB')}"

spark.read.format("jdbc") \
    .option("url", url) \
    .option("query", "SELECT current_user AS db_user, current_database() AS db_name") \
    .option("user", os.getenv("POSTGRES_USER")) \
    .option("password", os.getenv("POSTGRES_PASSWORD")) \
    .option("driver", "org.postgresql.Driver") \
    .load() \
    .show()

spark.stop()