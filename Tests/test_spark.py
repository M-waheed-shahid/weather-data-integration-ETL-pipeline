import os
import sys

# Make Spark use the venv's Python for its workers
os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SparkTest").master("local[*]").getOrCreate()
df = spark.createDataFrame([{"city": "Karachi", "temp": 25.0}])
df.show()
print("Spark version:", spark.version)
spark.stop()