from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.window import Window

from utils.helpers import *
from config.settings import *

#read bronze dataset
print('reading bronze dataset ..')
bronze_data=read_data(spark,BRONZE_TABLE)

#transformation
print('starting data transformation ..')
clean_data=transform(bronze_data)

#write to silver table
print('starting to write into silver ..')
write_to_silver(spark,clean_data,SILVER_TABLE)