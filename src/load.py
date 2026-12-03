import structlog
import polars as pl
from sqlalchemy import create_engine, text
import os

logger = structlog.get_logger()

SILVER_DIR = "/opt/airflow/data/silver"

def upsert_table(engine, df, table_name, schema, pk_columns):
    """Helper function to perform UPSERT into PostgreSQL."""
    # TODO: Khởi tạo bảng tạm (temp_table) trong PostgreSQL
    # Gợi ý: Dùng pandas.DataFrame.to_sql(..., if_exists="replace")
    # TODO: Tạo câu SQL INSERT ... ON CONFLICT (...) DO UPDATE SET ...
    # để upsert dữ liệu từ bảng tạm vào bảng chính, sau đó DROP bảng tạm.
    
    # YOUR CODE HERE
    from sqlalchemy import text

    # 1. Chuyển từ Polars sang Pandas (nếu df đang là Polars DataFrame)
    pdf = df.to_pandas() if hasattr(df, "to_pandas") else df

    # 2. Đổ dữ liệu vào bảng tạm trong PostgreSQL
    temp_table = f"temp_{table_name}"
    pdf.to_sql(
        name=temp_table,
        con=engine,
        schema=schema,
        if_exists="replace",
        index=False,
        chunksize=10000,
    )

    cols = list(pdf.columns)
    cols_str = ", ".join([f'"{c}"' for c in cols])
    pk_str = ", ".join([f'"{pk}"' for pk in pk_columns])

    update_cols = [c for c in cols if c not in pk_columns]
    if update_cols:
        update_str = ", ".join([f'"{c}" = EXCLUDED."{c}"' for c in update_cols])
        conflict_action = f"DO UPDATE SET {update_str}"
    else:
        conflict_action = "DO NOTHING"

    upsert_sql = f"""
        INSERT INTO "{schema}"."{table_name}" ({cols_str})
        SELECT {cols_str} FROM "{schema}"."{temp_table}"
        ON CONFLICT ({pk_str})
        {conflict_action};
    """
    drop_sql = f'DROP TABLE IF EXISTS "{schema}"."{temp_table}";'

    with engine.begin() as conn:
        conn.execute(text(upsert_sql))
        conn.execute(text(drop_sql))

def load_to_gold(**kwargs):
    """
    Load data from Silver layer to Gold layer (PostgreSQL Data Mart).
    Uses SQLAlchemy for UPSERT insertion.
    """
    run_id = kwargs.get('dag_run', None)
    log = logger.bind(run_id=run_id.run_id if run_id else "manual")
    
    db_url = "postgresql+psycopg2://admin:password@datamart:5432/ecommerce"
    engine = create_engine(db_url)
    
    try:
        log.info("Loading Dimension: dim_customers...")
        # TODO: Đọc dim_customers.parquet và gọi hàm upsert_table để đưa vào bảng "dim_customers" trong PostgreSQL
        
        # YOUR CODE HERE
        # YOUR CODE HERE
        # YOUR CODE HERE
        dim_customers = pl.read_parquet(f"{SILVER_DIR}/dim_customers.parquet")
        upsert_table(
            engine=engine,
            df=dim_customers,
            table_name="dim_customers",
            schema="gold",
            pk_columns=["customer_id"],
        )   
        log.info("Loading Dimension: dim_products...")
        # TODO: Đọc dim_products.parquet và gọi hàm upsert_table
        
        # YOUR CODE HERE
        dim_products = pl.read_parquet(f"{SILVER_DIR}/dim_products.parquet")
        upsert_table(
            engine=engine,
            df=dim_products,
            table_name="dim_products",
            schema="gold",
            pk_columns=["product_id"],
        )
        
        log.info("Loading Dimension: dim_sellers...")
        # TODO: Đọc dim_sellers.parquet và gọi hàm upsert_table
        
        # YOUR CODE HERE
        dim_sellers = pl.read_parquet(f"{SILVER_DIR}/dim_sellers.parquet")
        upsert_table(
            engine=engine,
            df=dim_sellers,
            table_name="dim_sellers",
            schema="gold",
            pk_columns=["seller_id"],
        )
        log.info("Loading Fact: fct_order_items...")
        # TODO: Đọc fct_order_items.parquet
        # Lưu ý chuyển đổi các cột Timestamp về định dạng phù hợp (vd datetime64[ns]) trước khi đẩy lên DB
        # Gọi hàm upsert_table
        
        # YOUR CODE HERE
        fct_order_items = pl.read_parquet(f"{SILVER_DIR}/fct_order_items.parquet")

        ts_cols = [
            "shipping_limit_date",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ]
        
        existing_ts_cols = [c for c in ts_cols if c in fct_order_items.columns]

        
        if existing_ts_cols:
            fct_order_items = fct_order_items.with_columns(
                pl.col(existing_ts_cols).cast(pl.Datetime("ns"), strict=False)
            )

        upsert_table(
            engine=engine,
            df=fct_order_items,
            table_name="fct_order_items",
            schema="gold",
            pk_columns=["order_id", "order_item_id"],
        )
        log.info("Loading Fact: fct_order_payments...")
        # TODO: Load fct_order_payments
        
        # YOUR CODE HERE
        fct_order_payments = pl.read_parquet(f"{SILVER_DIR}/fct_order_payments.parquet")
        upsert_table(
            engine=engine,
            df=fct_order_payments,
            table_name="fct_order_payments",
            schema="gold",
            pk_columns=["order_id", "payment_sequential"],
        )
        log.info("Loading Fact: fct_order_reviews...")
        # TODO: Load fct_order_reviews (nhớ xử lý timestamp cho các cột review)
        
        # YOUR CODE HERE

        fct_order_reviews = pl.read_parquet(f"{SILVER_DIR}/fct_order_reviews.parquet")

        ts_cols = [
            "review_creation_date",
            "review_answer_timestamp",
        ]
        existing_ts_cols = [c for c in ts_cols if c in fct_order_reviews.columns]

        if existing_ts_cols:
            fct_order_reviews = fct_order_reviews.with_columns(
                pl.col(existing_ts_cols).cast(pl.Datetime("ns"), strict=False)
            )

        upsert_table(
            engine=engine,
            df=fct_order_reviews,
            table_name="fct_order_reviews",
            schema="gold",
            pk_columns=["review_id", "order_id"],
        )
        log.info("load_to_gold_success")
                 
    except Exception as e:
        log.exception("load_to_gold_failed")
        raise e

if __name__ == "__main__":
    load_to_gold()
