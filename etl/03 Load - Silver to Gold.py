from pyspark.sql import functions as F
from pyspark.sql.window import Window

from utils.helpers import *
from config.settings import *

# read silver table
clean_data=read_data(spark,SILVER_TABLE)

# create star schema
create_star_schema()

# write to dim region
write_to_gold_dim_region(clean_data,GOLD_DIM_REG_TABLE)

# write to dim loc
write_to_gold_dim_location(clean_data,GOLD_FACT_TABLE)

# write to fact
write_to_gold_fact(clean_data,GOLD_DIM_LOCATION_TABLE)