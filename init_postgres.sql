-- PostgreSQL Initialization Script for Sales Analytics
-- This script creates the necessary tables for storing Flink processed data

-- Create database if it doesn't exist (this will be handled by docker-compose)
-- CREATE DATABASE IF NOT EXISTS sales_analytics;

-- Connect to the database
-- \c sales_analytics;

-- Create transactions table to store raw transaction data
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id VARCHAR(255) PRIMARY KEY,
    product_id VARCHAR(255),
    product_name VARCHAR(255),
    product_category VARCHAR(255),
    product_price DECIMAL(10,2),
    product_quantity INTEGER,
    product_brand VARCHAR(255),
    total_amount DECIMAL(15,2),
    currency VARCHAR(10),
    customer_id VARCHAR(255),
    transaction_date TIMESTAMP,
    payment_method VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create sales_per_category table for aggregated data
CREATE TABLE IF NOT EXISTS sales_per_category (
    id SERIAL PRIMARY KEY,
    transaction_date DATE,
    category VARCHAR(255),
    total_sales DECIMAL(15,2),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(transaction_date, category)
);

-- Create sales_per_day table for daily aggregations
CREATE TABLE IF NOT EXISTS sales_per_day (
    id SERIAL PRIMARY KEY,
    transaction_date DATE UNIQUE,
    total_sales DECIMAL(15,2),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create sales_per_month table for monthly aggregations
CREATE TABLE IF NOT EXISTS sales_per_month (
    id SERIAL PRIMARY KEY,
    sale_year INTEGER,
    sale_month INTEGER,
    total_sales DECIMAL(15,2),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(sale_year, sale_month)
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_transactions_date ON transactions(transaction_date);
CREATE INDEX IF NOT EXISTS idx_transactions_category ON transactions(product_category);
CREATE INDEX IF NOT EXISTS idx_transactions_customer ON transactions(customer_id);
CREATE INDEX IF NOT EXISTS idx_sales_category_date ON sales_per_category(transaction_date);
CREATE INDEX IF NOT EXISTS idx_sales_day_date ON sales_per_day(transaction_date);
CREATE INDEX IF NOT EXISTS idx_sales_month_year_month ON sales_per_month(sale_year, sale_month);

-- Insert some sample data for testing
INSERT INTO transactions (
    transaction_id, product_id, product_name, product_category,
    product_price, product_quantity, product_brand, total_amount,
    currency, customer_id, transaction_date, payment_method
) VALUES
    ('test-001', 'prod-001', 'Test Product', 'Electronics', 99.99, 1, 'TestBrand', 99.99, 'USD', 'cust-001', CURRENT_TIMESTAMP, 'Credit Card')
ON CONFLICT (transaction_id) DO NOTHING;

-- Display table information
\dt

-- Show sample data
SELECT 'Transactions count:' as info, COUNT(*) as count FROM transactions;
SELECT 'Sales per category count:' as info, COUNT(*) as count FROM sales_per_category;
SELECT 'Sales per day count:' as info, COUNT(*) as count FROM sales_per_day;
SELECT 'Sales per month count:' as info, COUNT(*) as count FROM sales_per_month;

COMMIT;