-- Create Gold Schema
CREATE SCHEMA IF NOT EXISTS gold;

-- Dimension Tables
CREATE TABLE IF NOT EXISTS gold.dim_customers (
    customer_id VARCHAR(50) PRIMARY KEY,
    customer_unique_id VARCHAR(50),
    customer_zip_code_prefix VARCHAR(10),
    customer_city VARCHAR(100),
    customer_state VARCHAR(5),
    customer_lat FLOAT,
    customer_lng FLOAT
);

-- TODO: Tạo bảng gold.dim_products
-- Gợi ý: product_id là PRIMARY KEY, các trường khác là VARCHAR hoặc INT.

CREATE TABLE IF NOT EXISTS gold.dim_products (
    product_id VARCHAR(50) PRIMARY KEY,
    product_category_name VARCHAR(100),
    product_name_length INTEGER,
    product_description_length INTEGER,
    product_photos_qty INTEGER,
    product_weight_g INTEGER,
    product_length_cm INTEGER,
    product_height_cm INTEGER,
    product_width_cm INTEGER 
);


-- TODO: Tạo bảng gold.dim_sellers
-- Gợi ý: seller_id là PRIMARY KEY, các trường khác là VARCHAR hoặc FLOAT.

CREATE TABLE IF NOT EXISTS gold.dim_sellers (
    seller_id VARCHAR(50) PRIMARY KEY,
    seller_zip_code_prefix VARCHAR(10),
    seller_city VARCHAR(100),
    seller_state VARCHAR(10)
);


-- Fact Tables
-- TODO: Tạo bảng gold.fct_order_items
-- Gợi ý: Khóa chính là (order_id, order_item_id). 
-- Các khóa ngoại: product_id, seller_id, customer_id (Tham chiếu đến các bảng Dimension)
-- Các trường ngày tháng sử dụng kiểu TIMESTAMP.

-- YOUR CODE HERE
CREATE TABLE IF NOT EXISTS gold.fct_order_items (
    order_id VARCHAR(50) NOT NULL,
    order_item_id INTEGER NOT NULL,
    product_id VARCHAR(50),
    seller_id VARCHAR(50),
    customer_id VARCHAR(50),
    shipping_limit_date TIMESTAMP,
    price NUMERIC(10,2),
    freight_value NUMERIC(10,2),

    PRIMARY KEY (order_id, order_item_id),

    FOREIGN KEY (product_id)
        REFERENCES gold.dim_products(product_id),

    FOREIGN KEY (seller_id)
        REFERENCES gold.dim_sellers(seller_id),

    FOREIGN KEY (customer_id)
        REFERENCES gold.dim_customers(customer_id)
);

-- TODO: Tạo bảng gold.fct_order_payments
-- Gợi ý: Khóa chính là (order_id, payment_sequential). Khóa ngoại customer_id.

CREATE TABLE IF NOT EXISTS gold.fct_order_payments (
    order_id VARCHAR(50) NOT NULL,
    payment_sequential INTEGER NOT NULL,
    customer_id VARCHAR(50),
    payment_type VARCHAR(50),
    payment_installments INTEGER,
    payment_value NUMERIC(10,2),

    PRIMARY KEY (order_id, payment_sequential),

    FOREIGN KEY (customer_id)
        REFERENCES gold.dim_customers(customer_id)
);


-- TODO: Tạo bảng gold.fct_order_reviews
-- Gợi ý: Khóa chính là (review_id, order_id). Khóa ngoại customer_id.

CREATE TABLE IF NOT EXISTS gold.fct_order_reviews (
    review_id VARCHAR(50) NOT NULL,
    order_id VARCHAR(50) NOT NULL,
    customer_id VARCHAR(50) NOT NULL,
    review_score INTEGER,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TIMESTAMP,
    review_answer_timestamp TIMESTAMP,

    PRIMARY KEY (review_id, order_id),

    FOREIGN KEY (customer_id)
        REFERENCES gold.dim_customers(customer_id)
);


-- Indexes for performance (Star Schema optimization)
-- TODO: Tạo các index cho các cột hay được dùng để JOIN hoặc LỌC (vd: product_id, seller_id, customer_id, order_status, order_purchase_timestamp)

-- YOUR CODE HERE

-- Indexes for performance

CREATE INDEX IF NOT EXISTS idx_fct_order_items_product_id
ON gold.fct_order_items(product_id);

CREATE INDEX IF NOT EXISTS idx_fct_order_items_seller_id
ON gold.fct_order_items(seller_id);

CREATE INDEX IF NOT EXISTS idx_fct_order_items_customer_id
ON gold.fct_order_items(customer_id);

CREATE INDEX IF NOT EXISTS idx_fct_order_payments_order_id
ON gold.fct_order_payments(order_id);

CREATE INDEX IF NOT EXISTS idx_fct_order_payments_customer_id
ON gold.fct_order_payments(customer_id);

CREATE INDEX IF NOT EXISTS idx_fct_order_reviews_customer_id
ON gold.fct_order_reviews(customer_id);

-- DLQ Table for tracking bad records
CREATE SCHEMA IF NOT EXISTS logging;
CREATE TABLE IF NOT EXISTS logging.dead_letter_queue (
    id SERIAL PRIMARY KEY,
    table_name VARCHAR(50),
    rejected_record JSONB,
    rejection_reason TEXT,
    rejected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
