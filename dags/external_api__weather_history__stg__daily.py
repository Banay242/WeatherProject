import pendulum
import logging
import requests
import json
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models.variable import Variable
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

# конфиги дага
OWNER = 'n_bainin'
DAG_ID = 'external_api__weather_history__stg__daily'

# используемые табл. в даге
# TARGET_TABLE = 'fct_avg_mag_day_earthquake'
# SCHEMA_STG = 'stg'

# dwh
PG_CONN = "postgres_dwh"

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


def extract_weather_api_s3(execution_date, **context):

    WEATHER_API_KEY = Variable.get("weather_api_key")

    weather_data = get_weather_history(
        date=execution_date,
        api_key=WEATHER_API_KEY,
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


def load_s3_to_stg_postgres(execution_date, **context):

    s3_hook = S3Hook(aws_conn_id='minio_s3')
    bucket_name = "prod"

    raw_obj_key = context['ti'].xcom_pull(task_ids='t_extract_weather_api_s3')

    raw_data_str = s3_hook.read_key(raw_obj_key, bucket_name=bucket_name)
    raw_json = json.loads(raw_data_str)


    forecast_day = raw_json.get("forecast", {}).get('forecastday', [{}])[0]
    day_data = forecast_day.get('day', {})

    logger.info(f"forecast_day is: {forecast_day}")

    # processed_rows = []
    # for day in forecast_day:




    # row = (
    #     execution_date,
    #     raw_json.get('location', {}).get('name'),
    #     day_data.get('avgtemp_c'),
    #     day_data.get('maxtemp_c'),
    #
    # )
    #
    # s3_hook = S3Hook(aws_conn_id='minio_s3')
    # s3_hook.load_string(
    #     string_data=json.dumps(weather_data),
    #     key=object_name,
    #     bucket_name=bucket_name,
    #     replace=True # перезапишет в случае перезапуска таски идемпотентность
    # )
    #
    # response = s3_hook.get_object()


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
        task_id="raw_api_s3",
        python_callable=extract_weather_api_s3,
        op_kwargs={'execution_date': '{{ ds }}'}
    )

    t_load_s3_to_stg_postgres = PythonOperator(
        task_id="load_s3_to_stg_postgres",
        python_callable=load_s3_to_stg_postgres,
        op_kwargs={'execution_date': '{{ ds }}'}
    )

    (
        start >>
        t_extract_weather_api_s3 >>
        t_load_s3_to_stg_postgres
    )