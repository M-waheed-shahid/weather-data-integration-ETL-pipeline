import os
import sys
from pyspark.sql.functions import (col, to_date, to_timestamp, round, date_format,
                                   month, quarter, year, explode, sequence, min, max)

# Make Spark workers use the same Python as the program (needed on Windows)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


def transform_weather_data(spark, raw_data):
    # All dates and times are UTC, not the laptop's time zone
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    df = spark.createDataFrame(raw_data)

    df = df.withColumn("observed_at_utc", to_timestamp(col("datetime")))
    df = df.withColumn("date", to_date(col("observed_at_utc"))) \
           .withColumn("date_key", date_format(col("date"), "yyyyMMdd").cast("int"))
    df = df.withColumn("temperature", round(col("temperature"), 2))
    df = df.withColumn("wind_speed", round(col("wind_speed"), 2))

    # city_key and condition_key are created by PostgreSQL, so the fact rows
    # carry owm_city_id and owm_code for the loader to look them up
    fact_df = df.select(
        "owm_city_id",
        col("condition_code").alias("owm_code"),
        "observed_at_utc",
        "date_key",
        col("temperature").alias("temperature_c"),
        col("humidity").alias("humidity_pct"),
        col("pressure").alias("pressure_hpa"),
        col("wind_speed").alias("wind_speed_ms"),
        col("cloudiness").alias("cloudiness_pct"),
        col("rain_1h").alias("rain_1h_mm"),
    ).dropDuplicates(["owm_city_id", "observed_at_utc"])

    city_df = df.select(
        "owm_city_id",
        "city_name",
        col("country").alias("country_code"),
        "latitude",
        "longitude",
    ).dropDuplicates(["owm_city_id"])

    # Every day from the earliest to the latest observation in this batch
    date_df = df.agg(min("date").alias("first"), max("date").alias("last")) \
        .select(explode(sequence(col("first"), col("last"))).alias("full_date")) \
        .select(
            date_format(col("full_date"), "yyyyMMdd").cast("int").alias("date_key"),
            "full_date",
            month("full_date").alias("month"),
            quarter("full_date").alias("quarter"),
            year("full_date").alias("year"),
        )

    condition_df = df.select(
        col("condition_code").alias("owm_code"),
        col("condition_main").alias("main_group"),
        col("condition_description").alias("description"),
    ).dropDuplicates(["owm_code"])

    return fact_df, city_df, date_df, condition_df


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("WeatherDataTransformer") \
        .master("local[*]") \
        .getOrCreate()

    sample = {
        'owm_city_id': 1174872, 'city_name': 'Karachi', 'country': 'PK',
        'latitude': 24.9056, 'longitude': 67.0822, 'temperature': 15.9,
        'humidity': 12, 'pressure': 1021, 'wind_speed': 2.06, 'cloudiness': 0,
        'rain_1h': 0.0, 'condition_code': 721, 'condition_main': 'Haze',
        'condition_description': 'haze', 'datetime': '2026-12-26T23:50:00'
    }
    test_data = [
        sample,
        {**sample, 'owm_city_id': 1172451, 'city_name': 'Lahore',
         'datetime': '2026-12-27T00:10:00'}
    ]

    for name, frame in zip(("Fact", "City", "Date", "Condition"),
                           transform_weather_data(spark, test_data)):
        print(f"{name} DataFrame:")
        frame.show()

    spark.stop()
