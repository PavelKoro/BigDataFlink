import os
from pyflink.table import EnvironmentSettings, TableEnvironment

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "pet_sales_json")
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://postgres:5432/petshop")
PG_USER = os.getenv("PG_USER", "lab")
PG_PASSWORD = os.getenv("PG_PASSWORD", "lab")

t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
t_env.get_config().set("pipeline.name", "kafka-json-to-pg-star")
t_env.get_config().set("parallelism.default", "1")

CSV_COLUMNS = """
id customer_first_name customer_last_name customer_age customer_email customer_country
customer_postal_code customer_pet_type customer_pet_name customer_pet_breed seller_first_name
seller_last_name seller_email seller_country seller_postal_code product_name product_category
product_price product_quantity sale_date sale_customer_id sale_seller_id sale_product_id
sale_quantity sale_total_price store_name store_location store_city store_state store_country
store_phone store_email pet_category product_weight product_color product_size product_brand
product_material product_description product_rating product_reviews product_release_date
product_expiry_date supplier_name supplier_contact supplier_email supplier_phone
supplier_address supplier_city supplier_country
""".split()

t_env.execute_sql(f"""
CREATE TABLE kafka_sales (
    event_id BIGINT,
    {", ".join(f"`{c}` STRING" for c in CSV_COLUMNS)}
) WITH (
    'connector' = 'kafka',
    'topic' = '{TOPIC}',
    'properties.bootstrap.servers' = '{BOOTSTRAP}',
    'properties.group.id' = 'pg-star-writer',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)
""")

def pg_sink(name, columns, key):
    t_env.execute_sql(f"""
    CREATE TABLE {name} (
        {columns},
        PRIMARY KEY ({key}) NOT ENFORCED
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{PG_URL}',
        'table-name' = 'petshop_star.{name}',
        'username' = '{PG_USER}',
        'password' = '{PG_PASSWORD}',
        'sink.buffer-flush.interval' = '1s',
        'sink.buffer-flush.max-rows' = '200'
    )
    """)


pg_sink("d_customer", """customer_key STRING, first_name STRING, last_name STRING, age INT, email STRING,
        country STRING, postal_code STRING, pet_type STRING, pet_name STRING, pet_breed STRING""", "customer_key")
pg_sink("d_seller", """seller_key STRING, first_name STRING, last_name STRING, email STRING,
        country STRING, postal_code STRING""", "seller_key")
pg_sink("d_store", """store_key STRING, store_name STRING, location STRING, city STRING, state STRING,
        country STRING, phone STRING, email STRING""", "store_key")
pg_sink("d_supplier", """supplier_key STRING, supplier_name STRING, contact STRING, email STRING, phone STRING,
        address STRING, city STRING, country STRING""", "supplier_key")
pg_sink("d_product", """product_key STRING, product_name STRING, category STRING, pet_category STRING,
        brand STRING, color STRING, size STRING, material STRING, price DECIMAL(10, 2), stock_qty INT,
        weight DECIMAL(10, 2), rating DECIMAL(3, 1), reviews INT, description STRING,
        release_date DATE, expiry_date DATE""", "product_key")
pg_sink("d_calendar", """date_key INT, full_date DATE, cal_year INT, cal_quarter INT, cal_month INT,
        month_name STRING, day_of_month INT""", "date_key")
pg_sink("f_sale", """event_id BIGINT, date_key INT, customer_key STRING, seller_key STRING, product_key STRING,
        store_key STRING, supplier_key STRING, quantity INT, total_price DECIMAL(10, 2),
        unit_price DECIMAL(10, 2)""", "event_id")

t_env.execute_sql("""
CREATE TEMPORARY VIEW sales AS
SELECT
    event_id,
    MD5(customer_email) AS customer_key,
    MD5(seller_email)   AS seller_key,
    MD5(store_email)    AS store_key,
    MD5(supplier_email) AS supplier_key,
    MD5(CONCAT_WS('|', product_name, product_category, pet_category, product_brand, product_color,
        product_size, product_material, product_price, product_quantity, product_weight, product_rating,
        product_reviews, product_release_date, product_expiry_date, product_description)) AS product_key,
    CAST(DATE_FORMAT(CAST(TO_DATE(sale_date, 'M/d/yyyy') AS TIMESTAMP), 'yyyyMMdd') AS INT) AS date_key,
    TO_DATE(sale_date, 'M/d/yyyy') AS sale_dt,

    customer_first_name, customer_last_name,
    CAST(NULLIF(TRIM(customer_age), '') AS INT) AS customer_age,
    customer_email, customer_country,
    NULLIF(TRIM(customer_postal_code), '') AS customer_postal_code,
    customer_pet_type, customer_pet_name, customer_pet_breed,

    seller_first_name, seller_last_name, seller_email, seller_country,
    NULLIF(TRIM(seller_postal_code), '') AS seller_postal_code,

    store_name, store_location, store_city,
    NULLIF(TRIM(store_state), '') AS store_state,
    store_country, store_phone, store_email,

    supplier_name, supplier_contact, supplier_email, supplier_phone, supplier_address,
    supplier_city, supplier_country,

    product_name, product_category, pet_category, product_brand, product_color, product_size,
    product_material, product_description,
    CAST(NULLIF(TRIM(product_price), '') AS DECIMAL(10, 2))  AS product_price,
    CAST(NULLIF(TRIM(product_quantity), '') AS INT)          AS product_quantity,
    CAST(NULLIF(TRIM(product_weight), '') AS DECIMAL(10, 2)) AS product_weight,
    CAST(NULLIF(TRIM(product_rating), '') AS DECIMAL(3, 1))  AS product_rating,
    CAST(NULLIF(TRIM(product_reviews), '') AS INT)           AS product_reviews,
    TO_DATE(product_release_date, 'M/d/yyyy') AS product_release_date,
    TO_DATE(product_expiry_date, 'M/d/yyyy')  AS product_expiry_date,

    CAST(NULLIF(TRIM(sale_quantity), '') AS INT) AS sale_quantity,
    -- выручку берём как есть: в данных sale_total_price не равен price * quantity
    CAST(NULLIF(TRIM(sale_total_price), '') AS DECIMAL(10, 2)) AS sale_total_price
FROM kafka_sales
WHERE event_id IS NOT NULL
""")

inserts = t_env.create_statement_set()
inserts.add_insert_sql("""
INSERT INTO d_customer
SELECT customer_key, customer_first_name, customer_last_name, customer_age, customer_email,
       customer_country, customer_postal_code, customer_pet_type, customer_pet_name, customer_pet_breed
FROM sales""")
inserts.add_insert_sql("""
INSERT INTO d_seller
SELECT seller_key, seller_first_name, seller_last_name, seller_email, seller_country, seller_postal_code
FROM sales""")
inserts.add_insert_sql("""
INSERT INTO d_store
SELECT store_key, store_name, store_location, store_city, store_state, store_country, store_phone, store_email
FROM sales""")
inserts.add_insert_sql("""
INSERT INTO d_supplier
SELECT supplier_key, supplier_name, supplier_contact, supplier_email, supplier_phone, supplier_address,
       supplier_city, supplier_country
FROM sales""")
inserts.add_insert_sql("""
INSERT INTO d_product
SELECT product_key, product_name, product_category, pet_category, product_brand, product_color,
       product_size, product_material, product_price, product_quantity, product_weight, product_rating,
       product_reviews, product_description, product_release_date, product_expiry_date
FROM sales""")
inserts.add_insert_sql("""
INSERT INTO d_calendar
SELECT date_key, sale_dt,
       CAST(YEAR(sale_dt) AS INT), CAST(QUARTER(sale_dt) AS INT), CAST(MONTH(sale_dt) AS INT),
       DATE_FORMAT(CAST(sale_dt AS TIMESTAMP), 'MMMM'), CAST(DAYOFMONTH(sale_dt) AS INT)
FROM sales""")
inserts.add_insert_sql("""
INSERT INTO f_sale
SELECT event_id, date_key, customer_key, seller_key, product_key, store_key, supplier_key,
       sale_quantity, sale_total_price, product_price
FROM sales""")

inserts.execute()