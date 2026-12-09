import os
from dotenv import load_dotenv

#load env
load_dotenv()

#declare global variables
PROJECT_CATALOG=os.getenv("PROJECT_CATALOG")
VOLUME_PATH=os.getenv("VOLUME_PATH")

BRONZE_TABLE=os.getenv("BRONZE_TABLE_NAME")

SILVER_TABLE=os.getenv("SILVER_TABLE_NAME")

GOLD_FACT_TABLE=os.getenv("GOLD_FACT")
GOLD_DIM_REG_TABLE=os.getenv("GOLD_DIM_REG")
GOLD_DIM_LOCATION_TABLE=os.getenv("GOLD_DIM_LOCATION")

BIGQUERY_PROJECT=os.getenv("BIGQUERY_PROJECT")
BIGQUERY_CREDENTIAL=os.getenv("BIGQUERY_CREDENTIAL")
BIGQUERY_TABLE=os.getenv("BIGQUERY_TABLE")