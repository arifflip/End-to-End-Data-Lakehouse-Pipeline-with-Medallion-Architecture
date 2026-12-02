# load config and function
from config.settings import BRONZE_TABLE, VOLUME_PATH
from utils.helpers import push_data_from_volume_to_bronze

# run ingest to bronze funtion
push_data_from_volume_to_bronze(spark, BRONZE_TABLE, VOLUME_PATH)