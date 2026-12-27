import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat, date_format, lit
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
sys.path.append(project_root)

load_dotenv(os.path.join(project_root, '.env'))

DB_USER = os.getenv('POSTGRES_USER')
DB_PASSWORD = os.getenv('POSTGRES_PASSWORD')
DB_HOST = os.getenv('POSTGRES_HOST')
DB_PORT = os.getenv('POSTGRES_PORT')
DB_NAME = os.getenv('POSTGRES_DB')
JDBC_JAR = os.getenv('POSTGRES_JDBC_JAR')

DB_URL = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
JDBC_URL = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"
SCHEMA_FILE = os.path.join(project_root, 'sql', 'schema.sql')

# Order matters: dimensions first, then the fact table that refers to them
MERGE_STATEMENTS = {
    "dim_city": """
        INSERT INTO dim_city (owm_city_id, city_name, country_code, latitude, longitude)
        SELECT owm_city_id, city_name, country_code, latitude, longitude
        FROM stg_city
        ON CONFLICT (owm_city_id) DO UPDATE SET
            city_name = EXCLUDED.city_name,
            country_code = EXCLUDED.country_code,
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude
    """,
    "dim_date": """
        INSERT INTO dim_date (date_key, full_date, month, quarter, year)
        SELECT date_key, to_date(date_key::text, 'YYYYMMDD'), month, quarter, year
        FROM stg_date
        ON CONFLICT (date_key) DO NOTHING
    """,
    "dim_weather_condition": """
        INSERT INTO dim_weather_condition (owm_code, main_group, description)
        SELECT owm_code, main_group, description
        FROM stg_condition
        ON CONFLICT (owm_code) DO NOTHING
    """,
    "fact_weather_observation": """
        INSERT INTO fact_weather_observation (
            city_key, observed_at_utc, date_key, condition_key, temperature_c,
            humidity_pct, pressure_hpa, wind_speed_ms, cloudiness_pct, rain_1h_mm)
        SELECT c.city_key, s.observed_at_utc::timestamptz, s.date_key, w.condition_key,
               s.temperature_c, s.humidity_pct, s.pressure_hpa, s.wind_speed_ms,
               s.cloudiness_pct, s.rain_1h_mm
        FROM stg_fact s
        JOIN dim_city c ON c.owm_city_id = s.owm_city_id
        JOIN dim_weather_condition w ON w.owm_code = s.owm_code
        ON CONFLICT (city_key, observed_at_utc) DO NOTHING
    """,
}


def create_spark_session():
    return SparkSession.builder \
        .appName("WeatherETL") \
        .config("spark.driver.extraClassPath", JDBC_JAR) \
        .master("local[*]") \
        .getOrCreate()


def create_tables():
    engine = create_engine(DB_URL)
    try:
        with open(SCHEMA_FILE, encoding='utf-8') as f:
            statements = [s.strip() for s in f.read().split(';') if s.strip()]
        with engine.begin() as connection:
            for statement in statements:
                connection.execute(text(statement))
        logger.info("Tables created successfully.")
    except Exception as e:
        logger.error(f"Error creating tables: {str(e)}")
        raise


def write_staging(df, table):
    df.write \
        .format("jdbc") \
        .option("url", JDBC_URL) \
        .option("dbtable", table) \
        .option("user", DB_USER) \
        .option("password", DB_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()


def load_data(fact_df, city_df, date_df, condition_df):
    logger.info("Starting data load process")
    engine = create_engine(DB_URL)
    try:
        # Sent as text with "+00" so no time zone setting can shift it
        fact_staging = fact_df.withColumn(
            "observed_at_utc",
            concat(date_format(col("observed_at_utc"), "yyyy-MM-dd HH:mm:ss"), lit("+00")))

        write_staging(city_df, "stg_city")
        write_staging(date_df.drop("full_date"), "stg_date")
        write_staging(condition_df, "stg_condition")
        write_staging(fact_staging, "stg_fact")
        logger.info("Staging tables loaded")

        # One transaction: either everything is merged or nothing is
        with engine.begin() as connection:
            for table, statement in MERGE_STATEMENTS.items():
                result = connection.execute(text(statement))
                logger.info(f"{table}: {result.rowcount} rows inserted or updated")
            connection.execute(text("DROP TABLE stg_city, stg_date, stg_condition, stg_fact"))
            connection.execute(text("REFRESH MATERIALIZED VIEW mv_daily_city_weather"))
    except Exception as e:
        logger.error(f"Error loading data: {str(e)}")
        raise

    logger.info("Data loading process completed")


if __name__ == "__main__":
    from api_client import fetch_weather_data
    from data_transformer import transform_weather_data

    create_tables()
    spark = create_spark_session()
    try:
        frames = transform_weather_data(spark, fetch_weather_data())
        load_data(*frames)
        logger.info("Loading the same batch again: the fact table should get 0 rows")
        load_data(*frames)
    finally:
        spark.stop()
