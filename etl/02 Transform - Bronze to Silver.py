from pyspark.sql import functions as F
from pyspark.sql.window import Window

from utils.helpers import *
from config.settings import *

#read bronze dataset
bronze_data=read_data(spark,BRONZE_TABLE)

#transformation
clean_data=transform(bronze_data)

#write to silver table
write_to_silver(clean_data,SILVER_TABLE)