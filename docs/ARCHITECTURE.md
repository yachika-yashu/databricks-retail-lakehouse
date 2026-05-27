# 🏗️ Databricks Medallion Architecture - Deep Dive

## Overview

The **Medallion Architecture** (also known as the "Multi-hop" architecture) is a data design pattern used to logically organize data lakehouse layers. This project implements a three-layer architecture: **Bronze**, **Silver**, and **Gold**.

---

## 📊 Layer Overview

### Layer 1: Bronze (Raw Data Ingestion)

**Purpose:** Raw data repository with no transformations

**Characteristics:**
- ✅ Data stored as-is from source systems
- ✅ Maintains full audit trail
- ✅ Enables data lineage tracking
- ✅ Supports re-processing if requirements change

**Data Flow:**
```
CSV/JSON/Parquet → DBFS → Bronze Delta Tables
customer.csv → bronze_customer
products.json → bronze_products
transactions.parquet → bronze_transactions
```

**Key Features:**
- Incremental append mode (append-only)
- Ingestion timestamp tracking
- Archive folder for processed files
- No schema enforcement

**Example Process:**
```python
# Load raw data
df = spark.read.csv("/path/to/customer.csv", header=True, inferSchema=True)

# Add ingestion timestamp
df_new = df.withColumn("ingestion_timestamp", current_timestamp())

# Append to bronze table
df_new.write.format("delta").mode("append").saveAsTable("bronze_customer")

# Move processed file to archive
dbutils.fs.move("source_path", "archive_path")
```

**Storage Model:** Delta Lake (Parquet format)
**Update Strategy:** Append-only
**Typical Size:** 100% of raw data

---

### Layer 2: Silver (Cleaned & Conformed Data)

**Purpose:** Apply business rules, data quality checks, and transformations

**Characteristics:**
- ✅ Data quality validations applied
- ✅ Business logic enforced
- ✅ Schema consistency enforced
- ✅ Handles schema evolution
- ✅ ACID transactions with merge strategy

**Data Quality Rules Applied:**

**Customer Table:**
```
✓ Email validation (not null)
✓ Age range validation (18-100)
✓ Remove negative total_purchase
✓ Create customer segments (High/Medium/Low)
✓ Calculate days_since_registration
```

**Product Table:**
```
✓ Price normalization (negative → 0)
✓ Stock quantity normalization (negative → 0)
✓ Rating validation (0-5 range)
✓ Price categorization (Premium/Standard/Budget)
✓ Stock status calculation
```

**Transaction Table:**
```
✓ Date format standardization
✓ Null validation (transaction_id, customer_id, product_id)
✓ Quantity normalization (negative → 0)
✓ Amount normalization (negative → 0)
✓ Order status derivation
```

**Key Features:**
- Incremental merge strategy
- Last_updated timestamp for tracking changes
- Deduplication on primary keys
- Schema evolution handling

**Example Process:**
```python
# Get last processed timestamp
last_processed = spark.sql("""
    SELECT MAX(last_updated) FROM silver_customers
""").collect()[0][0]

# Default to 1900 if null (first run)
last_processed = "1900-01-01" if last_processed is None else last_processed

# Create incremental view with new data only
spark.sql(f"""
    CREATE TEMP VIEW silver_incremental AS
    SELECT * FROM bronze_customer
    WHERE ingestion_timestamp > '{last_processed}'
    AND email IS NOT NULL
    AND age BETWEEN 18 AND 100
    AND total_purchase >= 0
""")

# Merge into silver table
spark.sql("""
    MERGE INTO silver_customers t
    USING silver_incremental s
    ON t.customer_id = s.customer_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
```

**Storage Model:** Delta Lake (Parquet format)
**Update Strategy:** Merge (ACID transactions)
**Typical Size:** 80-90% of raw data (after quality filtering)
**Processing Frequency:** Daily or as-needed

---

### Layer 3: Gold (Business-Ready Aggregates)

**Purpose:** Optimized analytics data for specific use cases and dashboards

**Characteristics:**
- ✅ Aggregated & pre-calculated metrics
- ✅ Optimized for query performance
- ✅ Directly connected to BI tools
- ✅ Business entity focus
- ✅ Real-time dashboards support

**Aggregations Provided:**

**gold_daily_sales**
```sql
SELECT 
    transaction_date,
    SUM(total_amount) as daily_total_sales
FROM silver_orders
GROUP BY transaction_date
ORDER BY transaction_date DESC
```

**gold_category_sales**
```sql
SELECT 
    p.category,
    SUM(o.total_amount) as total_sales,
    COUNT(*) as transaction_count,
    AVG(o.total_amount) as avg_order_value
FROM silver_orders o
JOIN silver_products p ON o.product_id = p.product_id
GROUP BY p.category
ORDER BY total_sales DESC
```

**Key Features:**
- Pre-calculated metrics
- Denormalized structure (for performance)
- Real-time data refresh
- Direct Power BI connectivity

**Example Process:**
```python
# Create daily sales aggregate
spark.sql("""
    CREATE TABLE gold_daily_sales AS
    SELECT 
        transaction_date,
        SUM(total_amount) as daily_total_sales,
        COUNT(*) as transaction_count
    FROM silver_orders
    GROUP BY transaction_date
""")

# Create category sales
spark.sql("""
    CREATE TABLE gold_category_sales AS
    SELECT 
        p.category,
        SUM(o.total_amount) as total_sales
    FROM silver_orders o
    JOIN silver_products p ON o.product_id = p.product_id
    GROUP BY p.category
""")
```

**Storage Model:** Delta Lake
**Update Strategy:** Full refresh or incremental
**Typical Size:** 5-10% of raw data (aggregated)
**Query Latency:** <100ms for most queries

---

## 🔄 Data Flow & Transformation Journey

```
┌─────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                              │
│        CSV | JSON | Parquet | Databases | APIs | Streams        │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
         ┌───────────────────────────────┐
         │    BRONZE LAYER               │
         │  (Raw Data Ingestion)         │
         │                               │
         │ ✓ No transformations          │
         │ ✓ Full audit trail            │
         │ ✓ Incremental append          │
         │ ✓ Archive processed files     │
         └───────────────────┬───────────┘
                             │
                             ▼
         ┌───────────────────────────────┐
         │    SILVER LAYER               │
         │  (Data Quality & Cleaning)    │
         │                               │
         │ ✓ Validation rules applied    │
         │ ✓ Business transformations    │
         │ ✓ Schema enforcement          │
         │ ✓ Incremental merge (ACID)    │
         │ ✓ Deduplication               │
         └───────────────────┬───────────┘
                             │
                             ▼
         ┌───────────────────────────────┐
         │    GOLD LAYER                 │
         │  (Analytics & Aggregates)     │
         │                               │
         │ ✓ Pre-calculated metrics      │
         │ ✓ Optimized for BI queries    │
         │ ✓ Real-time dashboards        │
         │ ✓ Business aggregations       │
         └───────────────────┬───────────┘
                             │
                             ▼
         ┌───────────────────────────────┐
         │    POWER BI DASHBOARDS        │
         │  (Visualization & Reporting)  │
         │                               │
         │ ✓ Real-time analytics         │
         │ ✓ Executive dashboards        │
         │ ✓ Multi-region insights       │
         └───────────────────────────────┘
```

---

## 🎯 Design Principles

### 1. **Separation of Concerns**
- Each layer has a single responsibility
- Clear boundaries between layers
- Easy to troubleshoot and maintain

### 2. **Data Reusability**
- Bronze layer enables re-processing
- Silver layer supports multiple gold tables
- One source of truth at each level

### 3. **Scalability**
- Horizontal scaling with Spark
- Partitioning strategies for large tables
- Optimized storage format (Delta/Parquet)

### 4. **Data Quality**
- Validations at each layer
- Reject invalid records (quality gates)
- Audit trail for compliance

### 5. **Performance**
- Incremental processing (not full reloads)
- Partitioning by time for faster queries
- Pre-aggregated gold layer metrics

### 6. **Maintainability**
- Version controlled notebooks
- Clear naming conventions
- Comprehensive documentation

---

## 📈 Performance Characteristics

| Metric | Bronze | Silver | Gold |
|--------|--------|--------|------|
| **Data Volume** | 100% | 85% | 5% |
| **Row Count** | 10B | 8.5B | 1M+ |
| **Query Latency** | 30-60s | 5-10s | <1s |
| **Write Frequency** | Daily | Daily | Real-time |
| **Storage Size** | 500GB+ | 400GB+ | 10GB+ |
| **Use Case** | Archival | Analytics | Dashboards |

---

## 🔐 Data Governance

### Layers & Access Control

```
Bronze (Raw):
├─ Data Engineers: Read/Write
├─ Analysts: Read-only
└─ Others: No access

Silver (Cleaned):
├─ Data Engineers: Read/Write
├─ Analysts: Read/Write
├─ Data Scientists: Read-only
└─ Others: No access

Gold (Aggregates):
├─ Data Engineers: Read/Write
├─ Analysts: Read/Write
├─ Business Users: Read-only
└─ BI Tools: Automated read
```

---

## 💡 Best Practices

### 1. **Incremental Processing**
- Only process new/changed data
- Use `last_updated` timestamps
- Implement checkpoints

### 2. **Data Quality**
- Validate at entry (Bronze)
- Clean at transformation (Silver)
- Monitor metrics (Gold)

### 3. **Error Handling**
- Log failures with details
- Implement retry logic
- Alert on anomalies

### 4. **Documentation**
- Document business rules
- Maintain data dictionary
- Track schema changes

### 5. **Testing**
- Validate transformations
- Check data consistency
- Monitor data drift

---

## 🚀 Advanced Patterns

### 1. **Slowly Changing Dimensions (SCD)**
```python
# Type 2: Add new row for changes
# Maintain valid_from and valid_to dates
```

### 2. **Partition Pruning**
```python
# Partition by date for efficient queries
df.write.partitionBy("year", "month").format("delta").mode("append").save()
```

### 3. **Data Versioning**
```python
# Use Delta time travel for data auditing
spark.read.format("delta").option("versionAsOf", 5).load()
```

### 4. **Multi-level Aggregations**
```
Bronze → Silver (Detail Level)
       → Gold (Hourly)
       → Gold (Daily)
       → Gold (Monthly)
```

---

## 📊 Monitoring & Observability

### Key Metrics to Track

- **Ingestion Rate:** Records/sec loaded into Bronze
- **Data Quality Score:** % records passing validations
- **Processing Time:** Duration of each layer
- **Query Performance:** Latency of Gold layer queries
- **Data Freshness:** Time lag from source to Gold

### Example Monitoring Query

```sql
SELECT 
    DATE(ingestion_timestamp) as ingestion_date,
    COUNT(*) as record_count,
    COUNT(CASE WHEN email IS NULL THEN 1 END) as null_emails,
    COUNT(CASE WHEN age NOT BETWEEN 18 AND 100 THEN 1 END) as invalid_ages
FROM bronze_customer
GROUP BY ingestion_date
ORDER BY ingestion_date DESC
```

---

## 🎓 Learning Resources

- Databricks Documentation: https://docs.databricks.com
- Delta Lake Guide: https://delta.io/learn
- Medallion Architecture: https://www.databricks.com/blog/2022/06/24/polishing-the-medallion.html

---

**Last Updated:** May 2026
