from __future__ import annotations

# Map ingest source_key to Bronze metadata columns (city, operator).
# Used both by the Spark job to stamp every row and by the DAG to enumerate
# raw/<prefix>/ folders in MinIO.
SOURCE_METADATA: dict[str, dict[str, str]] = {
    "citibike_nyc": {
        "raw_prefix": "citibike_nyc",
        "city": "nyc",
        "operator": "citibike",
    },
    "citibike_jc": {
        "raw_prefix": "citibike_jc",
        "city": "jc",
        "operator": "citibike",
    },
    "divvy": {
        "raw_prefix": "divvy",
        "city": "chicago",
        "operator": "divvy",
    },
    "capitalbikeshare": {
        "raw_prefix": "capitalbikeshare",
        "city": "dc",
        "operator": "capital_bikeshare",
    },
    "baywheels": {
        "raw_prefix": "baywheels",
        "city": "sf",
        "operator": "baywheels",
    },
}

RAW_BUCKET = "raw"
BRONZE_TABLE = "lakehouse.bronze.trips"
