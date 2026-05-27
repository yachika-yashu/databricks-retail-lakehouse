# 🔄 ETL Workflow - Step-by-Step Guide

Complete walkthrough of the end-to-end ETL pipeline for GlobalRetail's data lakehouse.

---

## 📋 Quick Reference

**Processing Flow:**
```
Data Source → Bronze (Ingest) → Silver (Transform) → Gold (Aggregate) → Power BI
     ↓             ↓                   ↓                    ↓              ↓
  Raw Files    Raw Tables         Cleaned Tables      Analytics Ready   Dashboards
  (CSV/JSON)   (Append)            (Merge/ACID)        (Pre-calc)     (Real-time)
```

---

## 🟤 Phase 1: BRONZE LAYER (Data Ingestion)

### Step 1.1: Create Bronze Database

**Notebook:** `Bronze_layer_DB_creation.ipynb`

```python
# Create the bronze database
spark.sql("CREATE DATABASE IF NOT EXISTS globalretail_bronze")

# Verify creation
spark.sql("SHOW DATABASES").show()

# Set as current database
spark.sql("USE globalretail_bronze")

# Verify current database
spark.sql("SELECT current_database()").show()
```

**What it does:**
- Creates a new database called `globalretail_bronze`
- Sets it as the working database for all subsequent operations
- Provides namespace for all bronze layer tables

**Expected Output:**
```
✓ Database created
✓ Current database: globalretail_bronze
```

---

### Step 1.2: Load Customer Data (CSV → Delta)

**Notebook:** `Bronze_layer_Customer_load.ipynb`

**Step A: Read CSV File**
```python
from pyspark.sql.functions import current_timestamp

file_path = "/Volumes/workspace/default/globalretail/bronze_layer/customer_data/customer.csv"

# Read CSV with header and schema inference
df = spark.read.csv(file_path, header=True, inferSchema=True)

# Preview the data
df.show(5)
```

**Step B: Add Ingestion Timestamp**
```python
# Add tracking column
df_new = df.withColumn("ingestion_timestamp", current_timestamp())

# Verify new column
df_new.show(5)
```

**Step C: Save as Delta Table**
```python
# Set database context
spark.sql("USE globalretail_bronze")

# Write to Delta table (append mode for incremental loads)
df_new.write.format("delta").mode("append").saveAsTable("bronze_customer")

# Verify table creation
spark.sql("SELECT * FROM bronze_customer LIMIT 5").show()
```

**Step D: Archive Processed File**
```python
import datetime

archive_folder = "/Volumes/workspace/default/globalretail/bronze_layer/customer_data/archive/"

# Create timestamped archive path
archive_filename = "customer_" + datetime.datetime.now().strftime("%Y%m%d%H%M%S")
archive_path = archive_folder + archive_filename

# Move file to archive
dbutils.fs.mv(file_path, archive_path)

print(f"✓ File moved to: {archive_path}")
```

**Process Diagram:**
```
customer.csv
    ↓
spark.read.csv()
    ↓
withColumn(ingestion_timestamp)
    ↓
write().saveAsTable("bronze_customer")
    ↓
bronze_customer table
    ↓
Archive: customer_20240527103045
```

---

### Step 1.3: Load Product Data (JSON → Delta)

**Notebook:** `Bronze_layer_Product_load.ipynb`

Similar to Step 1.2, but with JSON format:

```python
# Read JSON file
df = spark.read.json("/path/to/products.json")

# Add ingestion timestamp
df_new = df.withColumn("ingestion_timestamp", current_timestamp())

# Save to Delta
spark.sql("USE globalretail_bronze")
df_new.write.format("delta").mode("append").saveAsTable("bronze_products")
```

**Key Difference:** `spark.read.json()` instead of `spark.read.csv()`

---

### Step 1.4: Load Transaction Data (Parquet → Delta)

**Notebook:** `Bronze_layer_transaction_load.ipynb`

```python
from pyspark.sql.functions import to_timestamp, col

# Read Parquet file
df = spark.read.parquet("/path/to/transactions.parquet")

# Convert transaction_date from string to timestamp
df_new = df.withColumn(
    "transaction_date", 
    to_timestamp(col("transaction_date"))
)

# Add ingestion timestamp
df_new = df_new.withColumn("ingestion_timestamp", current_timestamp())

# Save to Delta
spark.sql("USE globalretail_bronze")
df_new.write.format("delta").mode("append").saveAsTable("bronze_transactions")
```

**Bronze Layer Complete! ✓**

---

## 🟡 Phase 2: SILVER LAYER (Data Transformation)

### Step 2.1: Create Silver Database

**Notebook:** `Silverlayer_DB.ipynb`

```python
spark.sql("CREATE DATABASE IF NOT EXISTS globalretail_silver")
spark.sql("USE globalretail_silver")
```

---

### Step 2.2: Transform Customer Data

**Notebook:** `Silverlayer_customer_load.ipynb`

**Step A: Create Table Structure**
```python
spark.sql("USE globalretail_silver")

spark.sql("""
    CREATE TABLE IF NOT EXISTS silver_customers (
        customer_id INTEGER,
        name STRING,
        email STRING,
        phone STRING,
        address STRING,
        city STRING,
        state STRING,
        zip_code STRING,
        country STRING,
        age INTEGER,
        registration_date DATE,
        total_purchase DECIMAL(18,2),
        customer_segment STRING,
        days_since_registration INTEGER,
        last_updated TIMESTAMP
    )
""")
```

**Step B: Get Last Processed Timestamp**
```python
# For incremental processing
last_processed = spark.sql("""
    SELECT MAX(last_updated) FROM silver_customers
""").collect()[0][0]

# Default to 1900 for first run
last_processed = "1900-01-01" if last_processed is None else last_processed

print(f"Last processed: {last_processed}")
```

**Step C: Create Incremental View**
```python
spark.sql(f"""
    CREATE TEMP VIEW bronze_incremental AS
    SELECT * FROM globalretail_bronze.bronze_customer
    WHERE ingestion_timestamp > '{last_processed}'
""")
```

**Step D: Apply Transformations**
```python
from pyspark.sql.functions import (
    when, datediff, current_date, col, current_timestamp
)

spark.sql("""
    CREATE TEMP VIEW silver_incremental AS
    SELECT
        customer_id,
        name,
        email,
        phone,
        address,
        city,
        state,
        zip_code,
        country,
        age,
        registration_date,
        total_purchase,
        -- Business Rules
        CASE 
            WHEN total_purchase > 10000 THEN 'High Value'
            WHEN total_purchase > 5000 THEN 'Medium Value'
            ELSE 'Low Value'
        END AS customer_segment,
        -- Calculate days since registration
        DATEDIFF(CURRENT_DATE, registration_date) as days_since_registration,
        -- Current timestamp
        CURRENT_TIMESTAMP() as last_updated
    FROM bronze_incremental
    WHERE email IS NOT NULL
        AND age BETWEEN 18 AND 100
        AND total_purchase >= 0
""")
```

**Business Rules Applied:**
- ✓ Email not null
- ✓ Age between 18-100
- ✓ Total purchase ≥ 0
- ✓ Customer segmentation based on purchase
- ✓ Days since registration calculated

**Step E: Merge into Silver Table**
```python
spark.sql("""
    MERGE INTO silver_customers t
    USING silver_incremental s
    ON t.customer_id = s.customer_id
    WHEN MATCHED THEN 
        UPDATE SET *
    WHEN NOT MATCHED THEN 
        INSERT *
""")
```

**Verification:**
```python
spark.sql("""
    SELECT 
        COUNT(*) as total_records,
        COUNT(DISTINCT customer_segment) as segments
    FROM silver_customers
""").show()
```

---

### Step 2.3: Transform Product Data

**Notebook:** `Silverlayer_product_load.ipynb`

Similar pattern with product-specific transformations:

```python
spark.sql("""
    CREATE TEMP VIEW silver_incremental_products AS
    SELECT
        product_id,
        name,
        category,
        description,
        -- Normalize negative prices
        CASE WHEN price < 0 THEN 0 ELSE price END as price,
        currency,
        -- Normalize negative stock
        CASE WHEN stock_quantity < 0 THEN 0 ELSE stock_quantity END as stock_quantity,
        -- Clamp ratings to 0-5
        CASE 
            WHEN rating < 0 THEN 0
            WHEN rating > 5 THEN 5
            ELSE rating
        END as rating,
        -- Price categorization
        CASE 
            WHEN price > 1000 THEN 'Premium'
            WHEN price > 100 THEN 'Standard'
            ELSE 'Budget'
        END as price_category,
        -- Stock status
        CASE 
            WHEN stock_quantity = 0 THEN 'Out of Stock'
            WHEN stock_quantity <= 50 THEN 'Low'
            WHEN stock_quantity <= 200 THEN 'Moderate'
            ELSE 'Sufficient'
        END as stock_status,
        CURRENT_TIMESTAMP() as last_updated
    FROM bronze_incremental_product
    WHERE name IS NOT NULL AND category IS NOT NULL
""")
```

---

### Step 2.4: Transform Transaction Data

**Notebook:** `Silverlayer_transactions_load.ipynb`

```python
spark.sql("""
    CREATE TEMP VIEW silver_incremental_orders AS
    SELECT
        transaction_id,
        customer_id,
        product_id,
        CAST(transaction_date AS DATE) as transaction_date,
        -- Normalize quantities
        CASE WHEN quantity < 0 THEN 0 ELSE quantity END as quantity,
        unit_price,
        -- Normalize amounts
        CASE WHEN total_amount < 0 THEN 0 ELSE total_amount END as total_amount,
        payment_method,
        store_id,
        region,
        -- Order status derivation
        CASE 
            WHEN quantity = 0 OR total_amount = 0 THEN 'Canceled'
            ELSE 'Completed'
        END as order_status,
        CURRENT_TIMESTAMP() as last_updated
    FROM bronze_incremental_order
    WHERE transaction_id IS NOT NULL
        AND customer_id IS NOT NULL
        AND product_id IS NOT NULL
""")
```

**Silver Layer Complete! ✓**

---

## 🟢 Phase 3: GOLD LAYER (Analytics & Aggregation)

### Step 3.1: Create Gold Database

**Notebook:** `Goldlayer_Db.ipynb`

```python
spark.sql("CREATE DATABASE IF NOT EXISTS globalretail_gold")
spark.sql("USE globalretail_gold")
```

---

### Step 3.2: Daily Sales Aggregation

**Notebook:** `Goldlayer_DailySales.ipynb`

```python
spark.sql("USE globalretail_gold")

spark.sql("""
    CREATE TABLE gold_daily_sales AS
    SELECT 
        transaction_date,
        SUM(total_amount) as daily_total_sales,
        COUNT(*) as transaction_count,
        AVG(total_amount) as avg_order_value,
        SUM(CASE WHEN order_status = 'Completed' THEN 1 ELSE 0 END) as completed_orders,
        SUM(CASE WHEN order_status = 'Canceled' THEN 1 ELSE 0 END) as canceled_orders
    FROM globalretail_silver.silver_orders
    GROUP BY transaction_date
    ORDER BY transaction_date DESC
""")

# Verify
spark.sql("SELECT * FROM gold_daily_sales LIMIT 30").show()
```

---

### Step 3.3: Category Sales Aggregation

**Notebook:** `Goldlayer_dailysalesby_category.ipynb`

```python
spark.sql("""
    CREATE TABLE gold_category_sales AS
    SELECT 
        p.category,
        SUM(o.total_amount) as total_sales,
        COUNT(*) as transaction_count,
        AVG(o.total_amount) as avg_order_value,
        COUNT(DISTINCT o.customer_id) as unique_customers,
        AVG(p.rating) as avg_rating
    FROM globalretail_silver.silver_orders o
    JOIN globalretail_silver.silver_products p 
        ON o.product_id = p.product_id
    GROUP BY p.category
    ORDER BY total_sales DESC
""")

# Verify
spark.sql("SELECT * FROM gold_category_sales").show()
```

**Gold Layer Complete! ✓**

---

## 📊 Phase 4: POWER BI INTEGRATION

### Step 4.1: Generate Access Token

1. In Databricks, click **Settings** (top right)
2. Navigate to **Developer** → **Manage Access Tokens**
3. Click **Generate New Token**
4. Set:
   - Comment: "Power BI Connection"
   - Lifetime: 1 day (or as needed)
5. Copy the token (visible once only!)

### Step 4.2: Connect Power BI Desktop

1. **Open Power BI Desktop**
2. Click **Get Data** → Search **Databricks**
3. Select **Azure Databricks** or **Databricks**
4. Fill in connection details:
   - **Server hostname:** Get from Databricks cluster settings
   - **HTTP path:** Get from JDBC/ODBC details
5. Click **OK**
6. **Authentication:** Select "Personal Access Token"
7. Paste the token you generated
8. Click **Connect**
9. Select tables: `gold_daily_sales`, `gold_category_sales`
10. Click **Load**

### Step 4.3: Create Dashboards

**Daily Sales Chart:**
```
X-Axis: transaction_date
Y-Axis: daily_total_sales
Chart Type: Line Chart
```

**Category Sales Chart:**
```
X-Axis: category
Y-Axis: total_sales
Chart Type: Bar Chart
```

**Power BI Integration Complete! ✓**

---

## ⏱️ Processing Timeline

```
Day 1 (Initial Load):
  Bronze  → Customer: 500M records
          → Products: 1M records
          → Transactions: 10B records (sample)
  
  Silver  → Cleaned customer data
          → Normalized product data
          → Validated transactions
  
  Gold    → Daily sales aggregates
          → Category sales breakdown

Daily Thereafter:
  Bronze  → Incremental: New files appended
  Silver  → Incremental: Only new data merged
  Gold    → Refresh: Latest aggregates calculated
  Power BI→ Auto-refresh: Latest dashboards
```

---

## 🔄 Scheduling (Optional)

### Databricks Jobs

For production, schedule these notebooks as jobs:

1. **Bronze Load:** Daily at 02:00 AM (off-peak)
2. **Silver Transform:** Daily at 03:00 AM
3. **Gold Aggregate:** Daily at 04:00 AM
4. **Power BI Refresh:** Automatically via gateway

---

## ✅ Validation Checklist

- [ ] Bronze database created
- [ ] All 3 bronze tables populated
- [ ] Silver database created
- [ ] All 3 silver tables transformed
- [ ] Gold database created
- [ ] Daily sales aggregated
- [ ] Category sales aggregated
- [ ] Power BI connected
- [ ] Dashboards displaying data
- [ ] Data quality checks pass

---

## 🐛 Troubleshooting

### Common Issues

**1. "File not found" error**
- Verify file path in DBFS
- Check bucket permissions
- Ensure file exists in correct location

**2. "Schema mismatch" error**
- Review source data schema
- Update column definitions
- Use `inferSchema=True` for dynamic detection

**3. "Table already exists" error**
- Use `CREATE TABLE IF NOT EXISTS`
- Or drop table first: `DROP TABLE IF EXISTS table_name`

**4. Power BI connection fails**
- Verify cluster is running
- Check access token validity
- Confirm hostname/HTTP path correct
- Check network connectivity

---

## 📈 Performance Tips

1. **Partition data:** By date for faster queries
2. **Optimize Delta:** Run `OPTIMIZE` after large loads
3. **Vacuum old versions:** Run `VACUUM` to save storage
4. **Cache frequently used tables:** Use `.cache()` for small tables
5. **Use column pruning:** Select only needed columns

---

**Last Updated:** May 2026
