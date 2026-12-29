import os
import sys
from prefect import flow, task
from prefect.cache_policies import NO_CACHE

flow_folder = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.abspath(os.path.join(flow_folder, '..'))
sys.path.insert(0, project_root)

from scripts.api_client import fetch_weather_data
from scripts.data_transformer import transform_weather_data
from scripts.data_loader import load_data, create_tables, create_spark_session

# NO_CACHE: Spark objects can't be saved or hashed by Prefect
create_tables_task = task(create_tables, name="create_tables",
                          retries=1, retry_delay_seconds=60, cache_policy=NO_CACHE)
extract_task = task(fetch_weather_data, name="extract",
                    retries=1, retry_delay_seconds=300, cache_policy=NO_CACHE)
transform_task = task(transform_weather_data, name="transform",
                      retries=1, retry_delay_seconds=60, cache_policy=NO_CACHE)
load_task = task(load_data, name="load",
                 retries=2, retry_delay_seconds=60, cache_policy=NO_CACHE)


@flow(name="weather_etl_pipeline")
def etl_process():
    spark = None
    try:
        create_tables_task()
        raw_data = extract_task()
        if not raw_data:
            raise ValueError("No data fetched from the API")
        spark = create_spark_session()
        fact_df, city_df, date_df, condition_df = transform_task(spark, raw_data)
        load_task(fact_df, city_df, date_df, condition_df)
    except Exception as e:
        print(f"Error in ETL process: {str(e)}")
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    if "--once" in sys.argv:
        etl_process()
    else:
        # Every hour, on the hour. limit=1 stops two runs overlapping.
        etl_process.serve(name="hourly-weather", cron="0 * * * *", limit=1)
