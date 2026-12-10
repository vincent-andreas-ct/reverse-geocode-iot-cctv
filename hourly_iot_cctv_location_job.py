from datetime import timedelta

import numpy as np
import pandas as pd
import pendulum
from airflow.decorators import task
from airflow.models import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook

with DAG(
    dag_id="hourly_job_object_counting",
    description="Hourly job of IoT object counting sensor data with Spark",
    schedule="00 * * * *",
    start_date=pendulum.datetime(year=2025, month=10, day=1, tz="Asia/Jakarta"),
    catchup=False,
    default_args={
        "owner": "data-engineer",
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["iot", "spark", "hourly"],
) as dag:

    @task
    def query_newly_added_cctv():
        eng_src = PostgresHook(postgres_conn_id="iot-cctv")
        eng_trg = PostgresHook(postgres_conn_id="dwh-dataset")

        # Fetch IoT CCTV from source database
        iot_cctv_df_src = eng_src.get_pandas_df(
            sql="""
                SELECT 
                    id, 
                    cctv_name, 
                    latitude, 
                    longitude, 
                    is_alive_icmp,
                    lastdate_check_alive_icmp
                FROM cctv_analytics.tpt_cctv"""
        )

        # Fetch IoT CCTV stored in target database
        iot_cctv_df_trg = eng_trg.get_pandas_df(
            sql="""
                SELECT 
                    id, 
                    cctv_name, 
                    latitude, 
                    longitude, 
                    is_alive_icmp,
                    lastdate_check_alive_icmp
                FROM cctv_343.tpt_cctv"""
        )

        diff_df = iot_cctv_df_src.loc[
            np.logical_not(iot_cctv_df_src["id"].isin(iot_cctv_df_trg["id"]))
        ]

        return diff_df