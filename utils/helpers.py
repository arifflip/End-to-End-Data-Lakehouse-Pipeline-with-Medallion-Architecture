import os
from dotenv import load_dotenv
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, FloatType

load_dotenv()

### ------------------------------------------------------
##  Ingestion
### ------------------------------------------------------

def print_recent_log(table_name) :
    df_history=spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 1")
    df_history.selectExpr(
        "version",
        "timestamp",
        "operation",
        "operationMetrics['numOutputRows'] AS rows_inserted",
    ).show()

def push_data_from_volume_to_bronze(spark,table_name,volume_path) :

    # create table if not exist
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name}")
    
    # pull data from volume to bronze table
    spark.sql(f"""
        COPY INTO {table_name}
        FROM '{volume_path}'
        FILEFORMAT = CSV
        PATTERN = '*.csv'
        FORMAT_OPTIONS (
            'header' = 'true',
            'delimiter' = '\\t',
            'inferSchema' = 'true'
        )
        COPY_OPTIONS (
            'mergeSchema' = 'true'
        )
    """)

    # check log
    print_recent_log(table_name)

### ------------------------------------------------------
##  Transformation
### ------------------------------------------------------

def read_data(spark,table_name) :
    df=spark\
        .read\
        .table(table_name)

    return df

def replace_value(column,char_old,char_new) :
    value=F.regexp_replace(column,char_old,char_new)
    return value

def extract_number(column) :
    value = F.regexp_extract(column,r'([0-9]+(?:[.,][0-9]+)*)',0)
    return value
    
def drop_duplicate(df, column) :
    window_function=Window.partitionBy(column).orderBy(F.desc(column))
    df=df\
        .withColumn("rownumber", F.row_number().over(window_function))\
        .filter(F.col("rownumber") == 1)\
        .drop("rownumber")
    return df
    
def standarize_phone_number(df,column) :
    df = df\
            .withColumn(column, F.when(F.col(column).startswith('08'), F.regexp_replace(column, "[^0-9]", "")).otherwise(F.col(column)))\
            .withColumn(column, F.when(F.col(column).startswith('08'), F.regexp_replace(column, "^08", "+62")).otherwise(F.col(column)))\
            .withColumn(column, F.regexp_replace(column, " ", ""))
    return df

def rename_column(df) :
    rename_map = {
    "id_lokasi": "location_id",
    "nama_lokasi": "location_name",
    "tag_lokasi": "location_tags",
    "url_lokasi": "location_url",
    "website_lokasi": "website",
    "alamat_lokasi": "address",
    "provinsi": "province",
    "kab_kota": "city_regency",
    "kecamatan": "district",
    "keluarahan_desa": "subdistrict_village",
    "kodepos": "postal_code",
    "latitude": "latitude",
    "longitude": "longitude",
    "nohp_lokasi": "phone_number",
    "jam_operasional": "operating_hours",
    "rating_lokasi": "rating",
    "review_lokasi": "reviews",
    "wkt_scraping": "scraped_at",
    "cleaned_at": "cleaned_at"}

    return df.withColumnsRenamed(rename_map)

def transform(df) :

    #applying transformation function
    clean_table=df\
        .transform(drop_duplicate, "id_lokasi")\
        .withColumn('clean_rating',F.round(extract_number('rating_lokasi').cast('float'),2))\
        .withColumn('clean_review',extract_number('review_lokasi'))\
        .withColumn('clean_review',replace_value('clean_review',',','').cast('int'))\
        .transform(standarize_phone_number, "nohp_lokasi")\
        .withColumn("nama_lokasi", F.initcap(F.col("nama_lokasi")))\
        .withColumn("wkt_scraping",  F.try_to_timestamp(F.col("wkt_scraping"), F.lit("dd/MM/yyyy HH:mm")))\
        .withColumn("cleaned_at", F.from_utc_timestamp(F.current_timestamp(), "Asia/Jakarta"))

    #renaming columns
    clean_table=rename_column(clean_table)

    return clean_table

def write_to_silver(df,table_name) :
    
    #create schema for silver table
    silver_schema = StructType([
    StructField("location_id", StringType(), False),
    StructField("location_name", StringType(), False),
    StructField("location_tags", StringType(), False),
    StructField("location_url", StringType(), False),
    StructField("website", StringType(), False),
    StructField("address", StringType(), False),
    StructField("province", StringType(), False),
    StructField("city_regency", StringType(), False),
    StructField("district", StringType(), False),
    StructField("subdistrict_village", StringType(), False),
    StructField("postal_code", IntegerType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
    StructField("phone_number", StringType(), False),
    StructField("operating_hours", StringType(), False),
    StructField("rating", FloatType(), False),
    StructField("reviews", IntegerType(), False),
    StructField("scraped_at", StringType(), False),
    StructField("cleaned_at", StringType(), False),
    ])

    #create empty table inside silver layer
    df_schema=spark.createDataFrame(data=[], schema=silver_schema)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name}
              AS
              SELECT * FROM {df_schema}")

    #upsert to silver table
    spark.sql(f"""
            MERGE INTO table_name AS T
            USING df AS S
            ON T.location_id = S.location_id
            WHEN MATCHED THEN
                UPDATE SET *
            WHEN NOT MATCHED THEN
                INSERT *
            """)
    
    # check log
    print_recent_log(table_name)

### ------------------------------------------------------
##  LOAD TO GOLD LAYER
### ------------------------------------------------------

# Create gold star schema table

def create_star_schema() :

    # region Dimension
    spark.sql(
    f"""CREATE TABLE IF NOT EXISTS {GOLD_DIM_REG_TABLE} (
        postal_code STRING NOT NULL,
        province STRING,
        city_regency STRING,
        district STRING,
        subdistrict_village STRING,
        CONSTRAINT pk_dim_region PRIMARY KEY (postal_code) RELY
    )""")

    # location Dimension
    spark.sql(
    f"""CREATE TABLE IF NOT EXISTS {GOLD_DIM_LOCATION_TABLE} (
        location_id STRING NOT NULL,
        location_name STRING,
        location_tags STRING,
        address STRING,
        latitude DOUBLE,
        longitude DOUBLE,
        location_url STRING,
        website STRING,
        phone_number STRING,
        operating_hours STRING,
        updated_at TIMESTAMP,
        CONSTRAINT pk_dim_location PRIMARY KEY (location_id) RELY
    )""")

    # fact table
    spark.sql(
    f"""CREATE TABLE IF NOT EXISTS {GOLD_FACT_TABLE} (
        location_id STRING NOT NULL,
        postal_code STRING NOT NULL,
        rating DOUBLE,
        reviews INT,
        scraped_at TIMESTAMP,
        cleaned_at TIMESTAMP,
        CONSTRAINT fk_fact_location FOREIGN KEY (location_id) REFERENCES gold.dim_location(location_id),
        CONSTRAINT fk_fact_region FOREIGN KEY (postal_code) REFERENCES gold.dim_region(postal_code))""")
    
    print_recent_log(GOLD_DIM_LOCATION_TABLE)
    print_recent_log(GOLD_DIM_REG_TABLE)
    print_recent_log(GOLD_FACT_TABLE)

def write_to_gold_dim_region(table_source,table_target) :
    spark.sql(f"""
    MERGE INTO {table_name} AS t
    USING (
        SELECT 
            COALESCE(NULLIF(TRIM(postal_code), ''), 'UNKNOWN') AS postal_code,
            province,
            city_regency,
            district,
            subdistrict_village
        FROM {table_target}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY COALESCE(NULLIF(TRIM(postal_code), ''), 'UNKNOWN') 
            ORDER BY cleaned_at DESC
        ) = 1
    ) AS s 
    ON t.postal_code = s.postal_code
    WHEN MATCHED THEN 
        UPDATE SET *
    WHEN NOT MATCHED THEN 
        INSERT *
    """)

    # check log
    print_recent_log(table_target)


def write_to_gold_dim_location(table_source,table_target) :
    spark.sql(f"""
    MERGE INTO {table_target} AS t
    USING (
        SELECT 
            location_id,
            location_name,
            location_tags,
            address,
            latitude,
            longitude,
            location_url,
            website,
            phone_number,
            operating_hours,
            CURRENT_TIMESTAMP() AS updated_at
        FROM {table_source}
        WHERE location_id IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY location_id 
            ORDER BY updated_at DESC
        ) = 1
    ) AS s
    ON t.location_id = s.location_id
    WHEN MATCHED THEN 
        UPDATE SET *
    WHEN NOT MATCHED THEN 
        INSERT *
              """)
    
    # check log
    print_recent_log(table_target)

def write_to_gold_fact(table_source,table_target) :
    spark.sql(
    f"""
    MERGE INTO {table_target} AS t
    USING (
        SELECT 
            location_id,
            COALESCE(NULLIF(TRIM(postal_code), ''), 'UNKNOWN') AS postal_code,
            rating,
            reviews,
            scraped_at,
            cleaned_at
        FROM {table_source}
        WHERE location_id IS NOT NULL 
        AND scraped_at IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY location_id, scraped_at
            ORDER BY scraped_at DESC
        ) = 1
    ) AS s
    ON t.location_id = s.location_id 
    AND t.scraped_at = s.scraped_at
    WHEN MATCHED THEN 
        UPDATE SET *
    WHEN NOT MATCHED THEN 
        INSERT *;
    """)

    # check log
    print_recent_log(table_target)