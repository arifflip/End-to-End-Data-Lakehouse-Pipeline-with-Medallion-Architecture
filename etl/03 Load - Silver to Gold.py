from pyspark.sql import functions as F
from pyspark.sql.window import Window

from utils.helpers import *
from config.settings import *

# read silver table
print("reading clean data from silver layer")
clean_data=read_data(spark,SILVER_TABLE)

# create star schema
print("creating star schema")
create_star_schema(spark,GOLD_DIM_REG_TABLE,GOLD_DIM_LOCATION_TABLE,GOLD_FACT_TABLE)

# write to dim region
print("ingetion to dim reg table")
write_to_gold_dim_region(spark,clean_data,GOLD_DIM_REG_TABLE)

# write to dim loc
print("ingetion to dim loc table")
write_to_gold_dim_location(spark,clean_data,GOLD_DIM_LOCATION_TABLE)

# write to fact
print("ingetion to fact table")
write_to_gold_fact(spark,clean_data,GOLD_FACT_TABLE)