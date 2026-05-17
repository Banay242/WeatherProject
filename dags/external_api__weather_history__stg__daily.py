import pendulum
import logging
import requests
import json
import duckdb
from psycopg2.extras import execute_values

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.models.variable import Variable


# конфиги дага
OWNER = 'n_bainin'
DAG_ID = 'external_api__weather_history__stg__daily'

# используемые табл. в даге
TARGET_TABLE = 'stg.weather_hourly'
SCHEMA_STG = 'stg'

# dwh
PG_CONN = "postgres_dwh"
MINIO_CONN = "minio_s3"


LONG_DESCRIPTION = """
"""

SHORT_DESCRIPTION = ""

args = {
    'owner': OWNER,
    'start_date': pendulum.datetime(2026, 5, 1, tz='Europe/Moscow'),
    'retries': 3,
    'retry_delay': pendulum.duration(hours=1),
    'catchup': True,
}

logger = logging.getLogger(__name__)


def get_weather_history(api_key, city_name, date):

    url = "https://api.weatherapi.com/v1/history.json"

    params = {
        "key": api_key,
        "q": city_name,
        "date": date,
    }

    try:
        response = requests.get(url, params=params, timeout=60)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.HTTPError as http_err:
        logger.warning(f"HTTP error: {http_err}")
        raise
    except requests.exceptions.RequestException as req_err:
        logger.warning(f"Request error: {req_err}")
        raise
    except Exception as err:
        logger.warning(f"Other error: {err}")
        raise


def extract_weather_api_s3(execution_date):

    weather_api_key = Variable.get("weather_api_key")

    weather_data = get_weather_history(
        date=execution_date,
        api_key=weather_api_key,
        city_name="Cherepovets"
    )

    bucket_name = "prod"
    object_name = f"weather/raw/dt={execution_date}/weather.json"

    s3_hook = S3Hook(aws_conn_id='minio_s3')
    s3_hook.load_string(
        string_data=json.dumps(weather_data),
        key=object_name,
        bucket_name=bucket_name,
        replace=True # перезапишет в случае перезапуска таски идемпотентность
    )

    logger.info(f"Weather data saved to s3://{bucket_name}/{object_name}")
    return object_name


def load_s3_to_postgres_stg(execution_date, ti):

    s3_object_key = ti.xcom_pull(task_ids='t_extract_weather_api_s3')
    if not s3_object_key:
        raise ValueError("S3 object key from XCom is empty.")
    bucket_name = "prod"
    s3_full_path = f's3://{bucket_name}/{s3_object_key}'

    s3_hook = S3Hook(aws_conn_id=MINIO_CONN)
    pg_hook = PostgresHook(postgres_conn_id=PG_CONN)

    s3_hook = S3Hook(aws_conn_id=MINIO_CONN)
    s3_conn = s3_hook.get_connection(MINIO_CONN)

    s3_endpoint = s3_conn.extra_dejson.get('endpoint_url', '').replace('http://', '').replace('https://', '')
    s3_access_key = s3_conn.login
    s3_secret_key = s3_conn.password
    s3_use_ssl = 'false' if 'http://' in s3_conn.extra_dejson.get('endpoint_url', '') else 'true'

    pg_hook = PostgresHook(postgres_conn_id=PG_CONN)

    duck_conn = duckdb.connect(database=':memory:')
    try:

        duck_conn.execute("INSTALL httpfs; LOAD httpfs;")
        duck_conn.execute(f"""
                SET s3_endpoint='{s3_endpoint}';
                SET s3_access_key_id='{s3_access_key}';
                SET s3_secret_access_key='{s3_secret_key}';
                SET s3_use_ssl={s3_use_ssl};
                SET s3_url_style='path';
            """)

        duck_sql = f"""
                WITH weather_parsed_source AS (
                    SELECT 
                        location.name AS city_name,
                        location.lat AS latitude,
                        location.lon AS longitude,
                        UNNEST(forecast.forecastday).hour AS hour_array
                    FROM read_json_auto('{s3_full_path}')
                ),

                hourly_metrics_flattened AS (
                    SELECT 
                        city_name,
                        latitude,
                        longitude,
                        CAST(UNNEST(hour_array).time AS TIMESTAMP) AS weather_ts,
                        CAST(UNNEST(hour_array).temp_c AS NUMERIC(5,2)) AS temp_c,
                        CAST(UNNEST(hour_array).condition.text AS VARCHAR(255)) AS condition_text,
                        CAST('{execution_date}' AS DATE) AS w_date
                    FROM weather_parsed_source
                )

                SELECT 
                    city_name,
                    latitude,
                    longitude,
                    weather_ts,
                    temp_c,
                    condition_text,
                    w_date
                FROM hourly_metrics_flattened;
            """

        logger.info("Extracting and parsing JSON via DuckDB...")
        parsed_records = duck_conn.execute(duck_sql).fetchall()

    finally:
        duck_conn.close()

    if not parsed_records:
        logger.warning(f"No records parsed for date {execution_date}")
        return

    logger.info(f"Connecting to Postgres to load data for {execution_date}...")
    pg_conn = pg_hook.get_conn()

    try:
        with pg_conn:
            with pg_conn.cursor() as cursor:

                delete_sql = f"DELETE FROM {TARGET_TABLE} WHERE log_date = %s;"
                cursor.execute(delete_sql, (execution_date,))
                logger.info(f"Deleted old records from {TARGET_TABLE} for date {execution_date}")

                insert_sql = f"""
                        INSERT INTO {TARGET_TABLE} (
                            city_name, latitude, longitude, weather_ts, temp_c, condition_text, log_date
                        ) VALUES %s;
                    """
                execute_values(cursor, insert_sql, parsed_records)
                logger.info(f"Successfully inserted {len(parsed_records)} rows into {TARGET_TABLE}")

    finally:
        pg_conn.close()



with DAG(
    dag_id=DAG_ID,
    schedule='0 5 * * *',
    default_args=args,
    description=SHORT_DESCRIPTION,
    tags=['stg', 'pg'],
    concurrency=1,
    max_active_runs=1,
    max_active_tasks=1
) as dag:
    dag.doc_md = LONG_DESCRIPTION

    start = EmptyOperator(
        task_id='start'
    )

    t_extract_weather_api_s3 = PythonOperator(
        task_id="t_extract_weather_api_s3",
        python_callable=extract_weather_api_s3,
        op_kwargs={'execution_date': '{{ ds }}'}
    )

    t_load_s3_to_postgres_stg = PythonOperator(
        task_id="t_load_s3_to_postgres_stg",
        python_callable=load_s3_to_postgres_stg,
        op_kwargs={'execution_date': '{{ ds }}'}
    )

    (
        start >>
        t_extract_weather_api_s3 >>
        t_load_s3_to_postgres_stg
    )