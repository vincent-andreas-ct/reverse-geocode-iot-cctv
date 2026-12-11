import logging
from datetime import timedelta

import numpy as np
import pandas as pd
import pendulum
from airflow.decorators import task
from airflow.models import DAG, Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import text
from sqlalchemy.schema import MetaData, Table

from reverse_geocoding import get_location, session_with_retry

logger = logging.getLogger(__name__)
with DAG(
    dag_id="hourly_job_object_counting",
    description="Hourly reverse geocoding job for IoT CCTV sensors",
    schedule="00 * * * *",
    start_date=pendulum.datetime(year=2025, month=10, day=1, tz="Asia/Jakarta"),
    catchup=False,
    default_args={
        "owner": "data-engineer",
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["iot", "hourly", "gmaps"],
) as dag:

    @task
    def query_newly_added_cctv() -> pd.DataFrame:
        eng_src = PostgresHook(postgres_conn_id="cctv_analytics_343")
        eng_trg = PostgresHook(postgres_conn_id="dwh-datalake")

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

    @task
    def process_incremental_data(df: pd.DataFrame) -> pd.DataFrame:
        # Clean lat long
        df["latitude"] = pd.to_numeric(df["latitude"], errors="raise").round(decimals=6)
        df["longitude"] = pd.to_numeric(
            df["longitude"].str.rstrip("."), errors="raise"
        ).round(decimals=6)

        # Drop missing and invalid lat long
        df = df.loc[
            np.logical_not(np.logical_or(df["latitude"] == 0.0, df["longitude"] == 0.0))
        ]
        df = df.dropna(subset=["latitude", "longitude"], how="any")

        # Skipped step if no new sensors
        if df.shape[0] == 0:
            return

        # Send to target table (temporarily)
        eng_trg = PostgresHook(postgres_conn_id="dwh-datalake").get_sqlalchemy_engine()
        with eng_trg.connect() as conn_trg, conn_trg.begin():
            conn_trg.execute(text("TRUNCATE TABLE cctv_343.stg_tpt_cctv"))
            df.to_sql(
                name="stg_tpt_cctv",
                con=conn_trg,
                schema="cctv_343",
                if_exists="append",
                index=False,
                method="multi",
                chunksize=5000,
            )

        # Apply distinct aggregation to save up Google Maps API hit
        # Note: some sites may contain more than one IoT CCTV sensors
        grouped_df = df.groupby(by=["latitude", "longitude"], as_index=False).agg(
            {"id": lambda x: ",".join(x.astype(pd.StringDtype()).dropna())}
        )
        return grouped_df

    @task
    def query_iot_location(df: pd.DataFrame | None):
        if df is None:
            logger.warning("No new sensors found, skipping steps")
            return

        geocode_location_api = Variable.get("geocode_location_api")
        geocode_location_api_key = Variable.get("geocode_location_api_key")
        eng_trg = PostgresHook(postgres_conn_id="dwh-datalake").get_sqlalchemy_engine()
        mapping_location_type = {
            "administrative_area_level_4": "kelurahan",
            "administrative_area_level_3": "kecamatan",
            "administrative_area_level_2": "kota",
            "administrative_area_level_1": "provinsi",
        }

        # Register table target
        tbl_trg = Table(
            "stg_tpt_cctv", MetaData(schema="cctv_343"), autoload_with=eng_trg
        )

        with session_with_retry() as session:
            for _, row in df.iterrows():
                # Query Google geocode API
                lat, long = row.latitude, row.longitude
                cctv_key = [int(ck) for ck in row.cctv_key.split(",")]
                location = get_location(
                    geocode_location_api, geocode_location_api_key, lat, long, session
                )

                # Parsed results from the API
                nearest = location.get("results", [{}])[0]
                address_components = nearest.get("addressComponents", [{}])
                parsed_nearest = {
                    each.get("types", ["unknown"])[0]: each.get("longText", "unknown")
                    for each in address_components
                }

                # Update the target table from the query results
                update_stmt = tbl_trg.update().where(
                    tbl_trg.columns["id"].in_(cctv_key)
                )

                update_values = {}
                for point, area in mapping_location_type.items():
                    update_values[area] = parsed_nearest.get(point, "unknown")

                with eng_trg.connect() as conn_trg, conn_trg.begin():
                    conn_trg.execute(update_stmt.values(**update_values))

    res_query_newly_added_cctv = query_newly_added_cctv()
    res_process_incremental_data = process_incremental_data(res_query_newly_added_cctv)
    query_iot_location(res_process_incremental_data)