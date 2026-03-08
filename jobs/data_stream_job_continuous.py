#!/usr/bin/env python3
import time
import sys
from datetime import timedelta

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment, EnvironmentSettings

class PostgreSQLSetup:
    def __init__(self, table_env):
        self.table_env = table_env
        self.postgres_url = 'jdbc:postgresql://postgres:5432/postgres'
        self.postgres_user = 'postgres'
        self.postgres_password = 'postgres'
        self.postgres_driver = 'org.postgresql.Driver'

    def create_tables(self):
        # Create transaction_sink table
        self.table_env.execute_sql(f"""
            CREATE TABLE transaction_sink (
                transaction_id STRING,
                product_id STRING,
                product_name STRING,
                product_category STRING,
                product_price DECIMAL(10,2),
                product_quantity INT,
                product_brand STRING,
                total_amount DECIMAL(15,2),
                currency STRING,
                customer_id STRING,
                transaction_date TIMESTAMP,
                payment_method STRING,
                PRIMARY KEY (transaction_id) NOT ENFORCED
            ) WITH (
                'connector' = 'jdbc',
                'url' = '{self.postgres_url}',
                'table-name' = 'transactions',
                'username' = '{self.postgres_user}',
                'password' = '{self.postgres_password}',
                'driver' = '{self.postgres_driver}'
            )
        """)

        # Create sales_category_sink table
        self.table_env.execute_sql(f"""
            CREATE TABLE sales_category_sink (
                transaction_date DATE,
                category STRING,
                total_sales DECIMAL(15,2),
                PRIMARY KEY (transaction_date, category) NOT ENFORCED
            ) WITH (
                'connector' = 'jdbc',
                'url' = '{self.postgres_url}',
                'table-name' = 'sales_per_category',
                'username' = '{self.postgres_user}',
                'password' = '{self.postgres_password}',
                'driver' = '{self.postgres_driver}',
                'sink.buffer-flush.max-rows' = '1',
                'sink.buffer-flush.interval' = '1s'
            )
        """)

        # Create sales_day_sink table
        self.table_env.execute_sql(f"""
            CREATE TABLE sales_day_sink (
                transaction_date DATE,
                total_sales DECIMAL(15,2),
                PRIMARY KEY (transaction_date) NOT ENFORCED
            ) WITH (
                'connector' = 'jdbc',
                'url' = '{self.postgres_url}',
                'table-name' = 'sales_per_day',
                'username' = '{self.postgres_user}',
                'password' = '{self.postgres_password}',
                'driver' = '{self.postgres_driver}',
                'sink.buffer-flush.max-rows' = '1',
                'sink.buffer-flush.interval' = '1s'
            )
        """)

        # Create sales_month_sink table
        self.table_env.execute_sql(f"""
            CREATE TABLE sales_month_sink (
                sale_year INT,
                sale_month INT,
                total_sales DECIMAL(15,2),
                PRIMARY KEY (sale_year, sale_month) NOT ENFORCED
            ) WITH (
                'connector' = 'jdbc',
                'url' = '{self.postgres_url}',
                'table-name' = 'sales_per_month',
                'username' = '{self.postgres_user}',
                'password' = '{self.postgres_password}',
                'driver' = '{self.postgres_driver}',
                'sink.buffer-flush.max-rows' = '1',
                'sink.buffer-flush.interval' = '1s'
            )
        """)

        print("PostgreSQL tables created successfully!")

# ------------------------------------------------------------------
# Environment Configuration for Continuous Streaming
# ------------------------------------------------------------------

env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)  # Reduced to 1 to match available TaskManager slots
# Disable checkpointing to avoid restart loops during development
#env.enable_checkpointing(30000)  # Checkpoint every 30 seconds

# Create table environment for database integration
table_env = StreamTableEnvironment.create(env)

# Create Kafka source table that connects to main.py's topic
table_env.execute_sql("""
    CREATE TABLE sales_transactions (
        transactionId STRING,
        productId STRING,
        productName STRING,
        productCategory STRING,
        productPrice DECIMAL(10,2),
        productQuantity INT,
        productBrand STRING,
        totalAmount DECIMAL(15,2),
        currency STRING,
        customerId STRING,
        transactionDate STRING,
        paymentMethod STRING,
        proctime AS PROCTIME()
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'sales_transactions',
        'properties.bootstrap.servers' = 'broker:29092',
        'format' = 'json',
        'scan.startup.mode' = 'earliest-offset',
        'properties.group.id' = 'flink-continuous-streaming-group',
        'json.fail-on-missing-field' = 'false',
        'json.ignore-parse-errors' = 'true'
    )
""")

print("Kafka source table created successfully!")

# Create PostgreSQL sink tables
postgres_setup = PostgreSQLSetup(table_env)
postgres_setup.create_tables()

# ------------------------------------------------------------------
# Continuous Streaming Job Execution
# ------------------------------------------------------------------

def execute_continuous_streaming():
    """Execute all streaming jobs as a single continuous job using StatementSet"""
    print("🚀 Setting up continuous streaming pipeline...")

    # Create StatementSet for continuous execution
    stmt_set = table_env.create_statement_set()

    print("✅ Adding streaming jobs to StatementSet...")

    # Job 1: Raw transactions streaming
    stmt_set.add_insert_sql("""
        INSERT INTO transaction_sink
        SELECT
            transactionId as transaction_id,
            productId as product_id,
            productName as product_name,
            productCategory as product_category,
            productPrice as product_price,
            productQuantity as product_quantity,
            productBrand as product_brand,
            totalAmount as total_amount,
            currency,
            customerId as customer_id,
            TO_TIMESTAMP(SUBSTRING(transactionDate, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss') as transaction_date,
            paymentMethod as payment_method
        FROM sales_transactions
        WHERE transactionId IS NOT NULL
    """)
    print("  📋 Raw transactions job added")

    # Job 2: Category aggregations streaming
    stmt_set.add_insert_sql("""
        INSERT INTO sales_category_sink
        SELECT
            CAST(TO_TIMESTAMP(SUBSTRING(transactionDate, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss') AS DATE) as transaction_date,
            CASE
                WHEN LOWER(productCategory) IN ('electronic', 'electronics') THEN 'electronics'
                ELSE LOWER(productCategory)
            END as category,
            SUM(totalAmount) as total_sales
        FROM sales_transactions
        WHERE transactionDate IS NOT NULL AND productCategory IS NOT NULL
        GROUP BY
            CAST(TO_TIMESTAMP(SUBSTRING(transactionDate, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss') AS DATE),
            CASE
                WHEN LOWER(productCategory) IN ('electronic', 'electronics') THEN 'electronics'
                ELSE LOWER(productCategory)
            END
    """)
    print("  📊 Category aggregations job added")

    # Job 3: Daily aggregations streaming
    stmt_set.add_insert_sql("""
        INSERT INTO sales_day_sink
        SELECT
            CAST(TO_TIMESTAMP(SUBSTRING(transactionDate, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss') AS DATE) as transaction_date,
            SUM(totalAmount) as total_sales
        FROM sales_transactions
        WHERE transactionDate IS NOT NULL
        GROUP BY

            CAST(TO_TIMESTAMP(SUBSTRING(transactionDate, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss') AS DATE)
    """)
    print("  📅 Daily aggregations job added")

    # Job 4: Monthly aggregations streaming
    stmt_set.add_insert_sql("""
            INSERT INTO sales_month_sink
            SELECT
                CAST(EXTRACT(YEAR FROM TO_TIMESTAMP(SUBSTRING(transactionDate, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss')) AS INT) as sale_year,
                CAST(EXTRACT(MONTH FROM TO_TIMESTAMP(SUBSTRING(transactionDate, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss')) AS INT) as sale_month,
                SUM(totalAmount) as total_sales
            FROM sales_transactions
            WHERE transactionDate IS NOT NULL
            GROUP BY
                EXTRACT(YEAR FROM TO_TIMESTAMP(SUBSTRING(transactionDate, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss')),
                EXTRACT(MONTH FROM TO_TIMESTAMP(SUBSTRING(transactionDate, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss'))
    """)
    print("  🗓️ Monthly aggregations job added")
    # Actually execute the StatementSet to start the streaming job
    result = stmt_set.execute()
    print("🚀 Streaming job submitted. Monitor Flink UI for status.")
    return result
# ------------------------------------------------------------------
# Main Execution
# ------------------------------------------------------------------

try:

    # Start continuous streaming
    job_result = execute_continuous_streaming()
    print("\n✅ Job submitted successfully - check Flink UI for status!")
    print("🌐 Monitor at: http://localhost:8081")

except Exception as e:
    print(f"\n💥 Error during streaming execution: {e}")
    print("📋 Check Flink UI for job status: http://localhost:8081")
    # Don't exit with error - let the job attempt to run
    pass
