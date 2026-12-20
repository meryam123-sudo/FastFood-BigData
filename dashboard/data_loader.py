import os
import boto3
import pandas as pd
import pyarrow.dataset as ds
import pyarrow.fs as fs
import streamlit as st

from botocore.config import Config
from deltalake import DeltaTable


BUCKET = "lake"

ENDPOINT = os.getenv(
    "MINIO_ENDPOINT",
    "http://localhost:9000"
)

ACCESS_KEY = os.environ["MINIO_ROOT_USER"]
SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]


@st.cache_resource
def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"}
        )
    )


@st.cache_resource
def get_filesystem():
    return fs.S3FileSystem(
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        endpoint_override=ENDPOINT,
        scheme="http",
        region="us-east-1"
    )


def verifier_connexion():
    response = get_s3_client().head_bucket(
        Bucket=BUCKET
    )

    return response["ResponseMetadata"]["HTTPStatusCode"] == 200


@st.cache_data(ttl=30)
def lire_parquet(prefix):
    dataset = ds.dataset(
        f"{BUCKET}/{prefix.strip('/')}",
        filesystem=get_filesystem(),
        format="parquet",
        partitioning="hive",
        exclude_invalid_files=True,
        ignore_prefixes=[".", "_"]
    )

    return dataset.to_table().to_pandas()


def charger_historique():
    return lire_parquet(
        "silver/orders_history/"
    )


def charger_streaming():
    return lire_parquet(
        "silver/orders_clean/"
    )


def charger_test_reprise():
    return lire_parquet(
        "tests/silver_reprise_120s/"
    )


@st.cache_data(ttl=15)
def charger_gold():
    table = DeltaTable(
        "s3://lake/gold/kpi_city_10min/",
        storage_options={
            "AWS_ENDPOINT_URL": ENDPOINT,
            "AWS_ACCESS_KEY_ID": ACCESS_KEY,
            "AWS_SECRET_ACCESS_KEY": SECRET_KEY,
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true"
        }
    )

    return table.to_pandas()


@st.cache_data(ttl=15)
def historique_delta():
    table = DeltaTable(
        "s3://lake/gold/kpi_city_10min/",
        storage_options={
            "AWS_ENDPOINT_URL": ENDPOINT,
            "AWS_ACCESS_KEY_ID": ACCESS_KEY,
            "AWS_SECRET_ACCESS_KEY": SECRET_KEY,
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true"
        }
    )

    return pd.DataFrame(table.history())


@st.cache_data(ttl=30)
def statistiques_stockage():
    client = get_s3_client()

    paginator = client.get_paginator(
        "list_objects_v2"
    )

    resultats = []

    for couche in ["bronze", "silver", "gold"]:
        nombre = 0
        taille = 0

        for page in paginator.paginate(
            Bucket=BUCKET,
            Prefix=f"{couche}/"
        ):
            for obj in page.get("Contents", []):
                nombre += 1
                taille += obj["Size"]

        resultats.append({
            "Couche": couche.capitalize(),
            "Objets": nombre,
            "Taille_MB": round(taille / 1024**2, 2)
        })

    return pd.DataFrame(resultats)


def charger_streaming_live():
    return lire_parquet("silver/orders_live/")


@st.cache_data(ttl=15)
def charger_gold_live():
    table = DeltaTable(
        "s3://lake/gold/kpi_city_live/",
        storage_options={
            "AWS_ENDPOINT_URL": ENDPOINT,
            "AWS_ACCESS_KEY_ID": ACCESS_KEY,
            "AWS_SECRET_ACCESS_KEY": SECRET_KEY,
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true"
        }
    )

    return table.to_pandas()

