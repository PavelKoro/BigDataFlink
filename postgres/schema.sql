CREATE SCHEMA IF NOT EXISTS petshop_star;
SET search_path TO petshop_star;

CREATE TABLE d_customer (
    customer_key CHAR(32) PRIMARY KEY,
    first_name   TEXT,
    last_name    TEXT,
    age          INT,
    email        TEXT,
    country      TEXT,
    postal_code  TEXT,
    pet_type     TEXT,
    pet_name     TEXT,
    pet_breed    TEXT
);

CREATE TABLE d_seller (
    seller_key  CHAR(32) PRIMARY KEY,
    first_name  TEXT,
    last_name   TEXT,
    email       TEXT,
    country     TEXT,
    postal_code TEXT
);

CREATE TABLE d_store (
    store_key  CHAR(32) PRIMARY KEY,
    store_name TEXT,
    location   TEXT,
    city       TEXT,
    state      TEXT,
    country    TEXT,
    phone      TEXT,
    email      TEXT
);

CREATE TABLE d_supplier (
    supplier_key  CHAR(32) PRIMARY KEY,
    supplier_name TEXT,
    contact       TEXT,
    email         TEXT,
    phone         TEXT,
    address       TEXT,
    city          TEXT,
    country       TEXT
);

CREATE TABLE d_product (
    product_key  CHAR(32) PRIMARY KEY,
    product_name TEXT,
    category     TEXT,
    pet_category TEXT,
    brand        TEXT,
    color        TEXT,
    size         TEXT,
    material     TEXT,
    price        NUMERIC(10, 2),
    stock_qty    INT,
    weight       NUMERIC(10, 2),
    rating       NUMERIC(3, 1),
    reviews      INT,
    description  TEXT,
    release_date DATE,
    expiry_date  DATE
);

CREATE TABLE d_calendar (
    date_key     INT PRIMARY KEY,  
    full_date    DATE NOT NULL,
    cal_year     INT,
    cal_quarter  INT,
    cal_month    INT,
    month_name   TEXT,
    day_of_month INT
);

CREATE TABLE f_sale (
    event_id     BIGINT PRIMARY KEY,  
    date_key     INT,
    customer_key CHAR(32),
    seller_key   CHAR(32),
    product_key  CHAR(32),
    store_key    CHAR(32),
    supplier_key CHAR(32),
    quantity     INT,
    total_price  NUMERIC(10, 2),  
    unit_price   NUMERIC(10, 2)   
);
