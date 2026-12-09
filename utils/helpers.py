import os
from dotenv import load_dotenv
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, FloatType

load_dotenv()

### ------------------------------------------------------
##  Ingestion
### ------------------------------------------------------

def print_recent_log(spark,table_name) :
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
    print_recent_log(spark,table_name)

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
    transformed_df=df\
        .transform(drop_duplicate, "id_lokasi")\
        .withColumn('rating_lokasi',F.round(extract_number('rating_lokasi').cast('float'),2))\
        .withColumn('review_lokasi',extract_number('review_lokasi'))\
        .withColumn('review_lokasi',replace_value('review_lokasi',',','').cast('int'))\
        .transform(standarize_phone_number, "nohp_lokasi")\
        .withColumn("nama_lokasi", F.initcap(F.col("nama_lokasi")))\
        .withColumn("wkt_scraping",  F.try_to_timestamp(F.col("wkt_scraping"), F.lit("dd/MM/yyyy HH:mm")))\
        .withColumn("cleaned_at", F.from_utc_timestamp(F.current_timestamp(), "Asia/Jakarta"))
        
    #drop column
    transformed_df=transformed_df.drop(F.col("rating"),F.col("reviews"))
    print("schema tranformed_df :")
    transformed_df.printSchema()

    #renaming columns
    clean_table=rename_column(transformed_df)
    print("schema clean_table :")
    clean_table.printSchema()
    clean_table.show(10)

    return clean_table

def write_to_silver(spark,silver_data,table_name) :
    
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
    StructField("cleaned_at", StringType(), False)])

    #create empty table inside silver layer
    df_schema = spark.createDataFrame([], silver_schema)

    df_schema.write \
        .format("delta") \
        .mode("ignore") \
        .saveAsTable(f"{table_name}")

    #upsert to silver table
    silver_data.createOrReplaceTempView("silver_source")
    spark.sql(f"""
            MERGE INTO {table_name} AS T
            USING silver_source AS S
            ON T.location_id = S.location_id
            WHEN MATCHED THEN
                UPDATE SET *
            WHEN NOT MATCHED THEN
                INSERT *
            """)
    
    # check log
    print_recent_log(spark,table_name)

### ------------------------------------------------------
##  LOAD TO GOLD LAYER
### ------------------------------------------------------

# Create gold star schema table

def create_star_schema(spark,GOLD_DIM_REG_TABLE,GOLD_DIM_LOCATION_TABLE,GOLD_FACT_TABLE) :
    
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
        CONSTRAINT fk_fact_location FOREIGN KEY (location_id) REFERENCES {GOLD_DIM_LOCATION_TABLE}(location_id),
        CONSTRAINT fk_fact_region FOREIGN KEY (postal_code) REFERENCES {GOLD_DIM_REG_TABLE}(postal_code))""")
    
    #print_recent_log(spark,GOLD_DIM_LOCATION_TABLE)
    #print_recent_log(spark,GOLD_DIM_REG_TABLE)
    ##print_recent_log(spark,GOLD_FACT_TABLE)

def write_to_gold_dim_region(spark,table_source,table_target) :

    table_source.createOrReplaceTempView("table_source")

    spark.sql(f"""
    MERGE INTO {table_target} AS t
    USING (
        SELECT 
            COALESCE(NULLIF(TRIM(postal_code), ''), 'UNKNOWN') AS postal_code,
            province,
            city_regency,
            district,
            subdistrict_village
        FROM table_source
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
    print_recent_log(spark,table_target)


def write_to_gold_dim_location(spark,table_source,table_target) :

    table_source.createOrReplaceTempView("table_source")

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
        FROM table_source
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
    print_recent_log(spark,table_target)

def write_to_gold_fact(spark,table_source,table_target) :
    
    table_source.createOrReplaceTempView("table_source")

    spark.sql(f"""
    MERGE INTO {table_target} AS t
    USING (
        SELECT 
            location_id,
            COALESCE(NULLIF(TRIM(postal_code), ''), 'UNKNOWN') AS postal_code,
            rating,
            reviews,
            scraped_at,
            cleaned_at
        FROM table_source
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
        INSERT *  """)

    # check log
    print_recent_log(spark,table_target)

### ------------------------------------------------------
##  WRITE TO BIGQUERY
### ------------------------------------------------------

def write_to_bigquery(bigquery,service_account,BIGQUERY_CREDENTIAL,sparkdf,target_table) :
    
    credentials = service_account.Credentials.from_service_account_file(BIGQUERY_CREDENTIAL)

    client = bigquery.Client(
        credentials=credentials,
        project=credentials.project_id
    )

    pdf=sparkdf.toPandas()

    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")

    job = client.load_table_from_dataframe(
        pdf,
        target_table,
        job_config=job_config
    )

    job.result()
    print("Upload completed!")
    print(f"Rows uploaded: {job.output_rows}")

def create_semantic_data(spark,GOLD_FACT_TABLE,GOLD_DIM_LOCATION_TABLE,GOLD_DIM_REG_TABLE) :
    
    #create dataset
    df_bigquery=spark.sql(f"""
    SELECT
        province,
        city_regency,
        district,
        location_tags,
        count(distinct fact.location_id) as total_location,
        SUM(CASE
                WHEN dim_loc.phone_number IS NOT NULL
                    THEN 1
                ELSE 0
            END)  as total_locations_with_phone,
        SUM(CASE
                WHEN dim_loc.website IS NOT NULL
                    THEN 1
                ELSE 0
        END)  as total_locations_with_website,
            SUM(CASE
                WHEN dim_loc.latitude IS NOT NULL AND dim_loc.latitude is not NULL
                    THEN 1
                ELSE 0
            END)  as total_locations_with_coordinate,
        SUM(CASE
                WHEN fact.rating > 4.5 AND fact.reviews > 100 
                    THEN 1
                ELSE 0
            END)  as tier_established,
        SUM(CASE
                WHEN fact.rating > 4 AND fact.reviews BETWEEN 20 AND 99 
                    THEN 1
                ELSE 0
            END)  as tier_growing,
        SUM(CASE
                WHEN fact.reviews < 20 
                    THEN 1
                ELSE 0
            END)  as tier_needs_boost,
        date_format(MAX(fact.scraped_at), 'dd/MM/yyyy HH:mm') as last_scraped_at,
        date_format(current_timestamp() + INTERVAL 7 HOURS, 'dd/MM/yyyy HH:mm')  as ingested_to_bigqueary_at
    FROM
        {GOLD_FACT_TABLE} as fact
    JOIN
        {GOLD_DIM_LOCATION_TABLE} as dim_loc
    ON
        fact.location_id = dim_loc.location_id
    JOIN
        {GOLD_DIM_REG_TABLE} as dim_reg
    ON
        fact.postal_code = dim_reg.postal_code
    GROUP BY
        1,2,3,4
        """)
    
    return df_bigquery



