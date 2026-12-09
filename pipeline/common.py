"""Shared config + connections for the seed (Step 2) and extract (Step 3) jobs."""

import os
import time

import boto3
import psycopg
from botocore.exceptions import ClientError
from pymongo import MongoClient

RDS_INSTANCE = os.environ.get("RDS_INSTANCE", "boston-db")
PG_DB = os.environ.get("PG_DB", "boston")
PG_MASTER_USER = os.environ.get("PG_MASTER_USER", "postgresuser")
PG_MASTER_PASSWORD = os.environ.get("PG_MASTER_PASSWORD", "postgrespw")
PG_ETL_USER = os.environ.get("PG_ETL_USER", "etluser")
PG_ETL_PASSWORD = os.environ.get("PG_ETL_PASSWORD", "etlpassword")
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongoadmin:mongopw@mongo:27017/?authSource=admin")
MONGO_DB = os.environ.get("MONGO_DB", "boston_geo")
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "lake")

# One entry per dataset. `baseline` = the Step 2 count we recorded by hand;
# both jobs fail loudly if the source or the extract disagrees with it.
DATASETS = {
    "listings": {
        "system": "postgres", "table": "listings", "file": "listings.csv",
        "baseline": 4368, "desc": "Inside Airbnb listings.csv (Boston)",
    },
    "crime_incidents": {
        "system": "postgres", "table": "crime_incidents", "file": "crime_incident_reports.csv",
        "baseline": 315850, "desc": "Analyze Boston Crime Incident Reports (2023 - to date)",
    },
    "airbnb_neighbourhoods": {
        "system": "mongo", "collection": "airbnb_neighbourhoods", "file": "neighbourhoods.geojson",
        "baseline": 26, "desc": "Inside Airbnb neighbourhoods.geojson (Boston)",
    },
    "neighborhood_boundaries": {
        "system": "mongo", "collection": "neighborhood_boundaries", "file": "boston_neighborhood_boundaries.json",
        "baseline": 26, "desc": "Analyze Boston Boston Neighborhood Boundaries",
    },
}


def log(tag, msg):
    print(f"[{tag}] {msg}", flush=True)


def ensure_rds_instance(tag):
    """Create the Floci RDS Postgres instance if needed; return its endpoint once available."""
    rds = boto3.client("rds")
    try:
        rds.create_db_instance(
            DBInstanceIdentifier=RDS_INSTANCE, Engine="postgres", DBInstanceClass="db.t3.micro",
            AllocatedStorage=20, DBName=PG_DB,
            MasterUsername=PG_MASTER_USER, MasterUserPassword=PG_MASTER_PASSWORD,
        )
        log(tag, f"creating RDS instance {RDS_INSTANCE}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBInstanceAlreadyExists", "DBInstanceAlreadyExistsFault"):
            raise
        log(tag, f"RDS instance {RDS_INSTANCE} exists")
    return wait_rds_endpoint(tag)


def wait_rds_endpoint(tag):
    rds = boto3.client("rds")
    while True:
        db = rds.describe_db_instances(DBInstanceIdentifier=RDS_INSTANCE)["DBInstances"][0]
        if db["DBInstanceStatus"] == "available":
            ep = db["Endpoint"]
            log(tag, f"RDS available at {ep['Address']}:{ep['Port']}")
            return ep
        time.sleep(2)


def pg_connect(endpoint, user, password, autocommit=True):
    deadline = time.monotonic() + 180
    while True:
        try:
            return psycopg.connect(host=endpoint["Address"], port=endpoint["Port"], dbname=PG_DB,
                                   user=user, password=password, autocommit=autocommit)
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def mongo_db():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=60_000)
    client.admin.command("ping")
    return client[MONGO_DB]
