# 📚 Data Dictionary - GlobalRetail Lakehouse

Complete reference for all tables, columns, and their data types across the three layers.

---

## 🟤 BRONZE LAYER (Raw Data)

### bronze_customer

**Source:** customer.csv  
**Format:** Delta Lake (Parquet)  
**Update Strategy:** Append-only  
**Partitioning:** None  

| Column | Data Type | Description | Constraints |
|--------|-----------|-------------|------------|
| customer_id | INTEGER | Unique customer identifier | PK |
| name | STRING | Customer full name | NOT NULL |
| email | STRING | Customer email address | Can be NULL |
| phone | STRING | Customer phone number | Can be NULL |
| address | STRING | Customer mailing address | Can be NULL |
| city | STRING | City of residence | Can be NULL |
| state | STRING | State/Province | Can be NULL |
| zip_code | STRING | Postal code | Can be NULL |
| country | STRING | Country code | Can be NULL |
| age | INTEGER | Customer age | Can be NULL, May be invalid |
| registration_date | DATE | Date customer registered | NOT NULL |
| total_purchase | DECIMAL(18,2) | Total purchase amount | Can be negative (invalid) |
| ingestion_timestamp | TIMESTAMP | When record was loaded | NOT NULL, Auto-generated |

**Sample Data:**
```
customer_id: 1001
name: John Doe
email: john@example.com
age: 35
total_purchase: 15500.00
ingestion_timestamp: 2024-05-27 10:30:45
```

---

### bronze_products

**Source:** products.json  
**Format:** Delta Lake (Parquet)  
**Update Strategy:** Append-only  
**Partitioning:** None  

| Column | Data Type | Description | Constraints |
|--------|-----------|-------------|------------|
| product_id | INTEGER | Unique product identifier | PK |
| name | STRING | Product name | NOT NULL |
| category | STRING | Product category | Can be NULL |
| description | STRING | Product description | Can be NULL |
| price | DECIMAL(10,2) | Product price | Can be negative (invalid) |
| currency | STRING | Currency code (USD, EUR, etc) | NOT NULL |
| stock_quantity | INTEGER | Available stock | Can be negative (invalid) |
| rating | DECIMAL(3,2) | Product rating | Can be 0-5 or invalid ranges |
| last_restocked | DATE | Last stock update date | Can be NULL |
| supplier_id | INTEGER | Supplier identifier | Can be NULL |
| sku | STRING | Stock Keeping Unit | NOT NULL |
| ingestion_timestamp | TIMESTAMP | When record was loaded | NOT NULL, Auto-generated |

**Sample Data:**
```
product_id: 5001
name: Premium Laptop
category: Electronics
price: 1299.99
stock_quantity: 150
rating: 4.5
ingestion_timestamp: 2024-05-27 10:35:20
```

---

### bronze_transactions

**Source:** transactions.parquet  
**Format:** Delta Lake (Parquet)  
**Update Strategy:** Append-only  
**Partitioning:** None  

| Column | Data Type | Description | Constraints |
|--------|-----------|-------------|------------|
| transaction_id | STRING | Unique transaction identifier | PK |
| customer_id | INTEGER | Customer who made purchase | FK to customer |
| product_id | INTEGER | Product purchased | FK to product |
| transaction_date | STRING | Date of transaction | Can be invalid format |
| quantity | INTEGER | Quantity purchased | Can be negative (invalid) |
| unit_price | DECIMAL(10,2) | Price per unit at time of purchase | NOT NULL |
| total_amount | DECIMAL(18,2) | Total transaction amount | Can be negative (invalid) |
| payment_method | STRING | How payment was made | Can be NULL |
| store_id | INTEGER | Store where transaction occurred | Can be NULL |
| region | STRING | Geographic region | Can be NULL |
| ingestion_timestamp | TIMESTAMP | When record was loaded | NOT NULL, Auto-generated |

**Sample Data:**
```
transaction_id: TXN-2024-001
customer_id: 1001
product_id: 5001
transaction_date: 2024-05-25
quantity: 2
total_amount: 2599.98
ingestion_timestamp: 2024-05-27 10:40:00
```

---

## 🟡 SILVER LAYER (Cleaned & Conformed)

### silver_customers

**Source:** bronze_customer (via incremental merge)  
**Format:** Delta Lake (Parquet)  
**Update Strategy:** Merge (ACID)  
**Partitioning:** Optional - by year/month of registration_date  

| Column | Data Type | Description | Constraints |
|--------|-----------|-------------|------------|
| customer_id | INTEGER | Unique customer identifier | PK |
| name | STRING | Customer full name | NOT NULL |
| email | STRING | Validated customer email | NOT NULL (cleaned) |
| phone | STRING | Customer phone number | Standardized format |
| address | STRING | Customer mailing address | Standardized |
| city | STRING | City of residence | NOT NULL |
| state | STRING | State/Province | NOT NULL |
| zip_code | STRING | Postal code | Standardized |
| country | STRING | Country code (ISO 3166) | NOT NULL |
| age | INTEGER | Validated age | 18-100 range only |
| registration_date | DATE | Date customer registered | NOT NULL |
| total_purchase | DECIMAL(18,2) | Total purchase amount | ≥ 0 (cleaned) |
| customer_segment | STRING | Customer value segment | HIGH/MEDIUM/LOW |
| days_since_registration | INTEGER | Days since customer joined | Calculated |
| last_updated | TIMESTAMP | Last modification time | Auto-generated |

**Business Rules Applied:**
- Email is validated (not null)
- Age must be between 18-100
- Total purchase must be ≥ 0
- Customer segment: HIGH (>$10K), MEDIUM (>$5K), LOW (≤$5K)
- Days since registration: DATEDIFF(TODAY, registration_date)

**Sample Data:**
```
customer_id: 1001
name: John Doe
email: john@example.com
age: 35
customer_segment: HIGH
days_since_registration: 1250
last_updated: 2024-05-27 10:45:30
```

---

### silver_products

**Source:** bronze_products (via incremental merge)  
**Format:** Delta Lake (Parquet)  
**Update Strategy:** Merge (ACID)  
**Partitioning:** Optional - by category  

| Column | Data Type | Description | Constraints |
|--------|-----------|-------------|------------|
| product_id | INTEGER | Unique product identifier | PK |
| name | STRING | Product name | NOT NULL |
| category | STRING | Product category | NOT NULL (cleaned) |
| description | STRING | Product description | Standardized |
| price | DECIMAL(10,2) | Normalized product price | ≥ 0 (cleaned) |
| currency | STRING | Currency code | Standardized |
| stock_quantity | INTEGER | Normalized stock | ≥ 0 (cleaned) |
| rating | DECIMAL(3,2) | Validated rating | 0-5 range only (clamped) |
| last_restocked | DATE | Last stock update date | Can be NULL |
| supplier_id | INTEGER | Supplier identifier | Can be NULL |
| sku | STRING | Stock Keeping Unit | NOT NULL |
| price_category | STRING | Categorized price tier | PREMIUM/STANDARD/BUDGET |
| stock_status | STRING | Stock availability status | OUT_OF_STOCK/LOW/MODERATE/SUFFICIENT |
| last_updated | TIMESTAMP | Last modification time | Auto-generated |

**Business Rules Applied:**
- Price normalization: negative → 0
- Stock normalization: negative → 0
- Rating clamping: <0 → 0, >5 → 5
- Price category: PREMIUM (>$1000), STANDARD ($100-$1000), BUDGET (<$100)
- Stock status:
  - OUT_OF_STOCK: quantity = 0
  - LOW: quantity ≤ 50
  - MODERATE: quantity ≤ 200
  - SUFFICIENT: quantity > 200

**Sample Data:**
```
product_id: 5001
name: Premium Laptop
category: Electronics
price: 1299.99
price_category: PREMIUM
stock_quantity: 150
stock_status: SUFFICIENT
rating: 4.5
last_updated: 2024-05-27 10:50:15
```

---

### silver_orders

**Source:** bronze_transactions (via incremental merge)  
**Format:** Delta Lake (Parquet)  
**Update Strategy:** Merge (ACID)  
**Partitioning:** By transaction_date (YYYY-MM-DD)  

| Column | Data Type | Description | Constraints |
|--------|-----------|-------------|------------|
| transaction_id | STRING | Unique transaction identifier | PK |
| customer_id | INTEGER | Customer who made purchase | NOT NULL (cleaned) |
| product_id | INTEGER | Product purchased | NOT NULL (cleaned) |
| transaction_date | DATE | Date of transaction | NOT NULL (formatted) |
| quantity | INTEGER | Quantity purchased | ≥ 0 (cleaned) |
| unit_price | DECIMAL(10,2) | Price per unit | NOT NULL |
| total_amount | DECIMAL(18,2) | Total transaction amount | ≥ 0 (cleaned) |
| payment_method | STRING | How payment was made | Standardized |
| store_id | INTEGER | Store location | Validated |
| region | STRING | Geographic region | Standardized |
| order_status | STRING | Order completion status | COMPLETED/CANCELED |
| last_updated | TIMESTAMP | Last modification time | Auto-generated |

**Business Rules Applied:**
- Null validation: transaction_id, customer_id, product_id NOT NULL
- Quantity normalization: negative → 0
- Amount normalization: negative → 0
- Transaction date: Cast to DATE format (YYYY-MM-DD)
- Order status:
  - CANCELED: quantity = 0 OR total_amount = 0
  - COMPLETED: quantity > 0 AND total_amount > 0

**Sample Data:**
```
transaction_id: TXN-2024-001
customer_id: 1001
product_id: 5001
transaction_date: 2024-05-25
quantity: 2
total_amount: 2599.98
order_status: COMPLETED
last_updated: 2024-05-27 10:55:00
```

---

## 🟢 GOLD LAYER (Analytics & Aggregates)

### gold_daily_sales

**Source:** silver_orders (aggregated)  
**Format:** Delta Lake (Parquet)  
**Update Strategy:** Full refresh or append  
**Partitioning:** By transaction_date  
**Refresh Frequency:** Real-time or daily  

| Column | Data Type | Description |
|--------|-----------|-------------|
| transaction_date | DATE | Date of sales | PK |
| daily_total_sales | DECIMAL(18,2) | Total revenue for the day |
| transaction_count | BIGINT | Number of transactions |
| avg_order_value | DECIMAL(18,2) | Average order value |
| completed_orders | BIGINT | Count of completed orders |
| canceled_orders | BIGINT | Count of canceled orders |

**SQL:**
```sql
SELECT 
    transaction_date,
    SUM(total_amount) as daily_total_sales,
    COUNT(*) as transaction_count,
    AVG(total_amount) as avg_order_value,
    SUM(CASE WHEN order_status = 'COMPLETED' THEN 1 ELSE 0 END) as completed_orders,
    SUM(CASE WHEN order_status = 'CANCELED' THEN 1 ELSE 0 END) as canceled_orders
FROM silver_orders
GROUP BY transaction_date
```

**Sample Data:**
```
transaction_date: 2024-05-25
daily_total_sales: 125000.00
transaction_count: 450
avg_order_value: 277.78
completed_orders: 445
canceled_orders: 5
```

---

### gold_category_sales

**Source:** silver_orders + silver_products (joined & aggregated)  
**Format:** Delta Lake (Parquet)  
**Update Strategy:** Full refresh or append  
**Partitioning:** None  
**Refresh Frequency:** Real-time or daily  

| Column | Data Type | Description |
|--------|-----------|-------------|
| category | STRING | Product category | PK |
| total_sales | DECIMAL(18,2) | Total revenue by category |
| transaction_count | BIGINT | Number of transactions |
| avg_order_value | DECIMAL(18,2) | Average order value |
| unique_customers | BIGINT | Unique customers who bought |
| avg_rating | DECIMAL(3,2) | Average product rating |

**SQL:**
```sql
SELECT 
    p.category,
    SUM(o.total_amount) as total_sales,
    COUNT(*) as transaction_count,
    AVG(o.total_amount) as avg_order_value,
    COUNT(DISTINCT o.customer_id) as unique_customers,
    AVG(p.rating) as avg_rating
FROM silver_orders o
JOIN silver_products p ON o.product_id = p.product_id
GROUP BY p.category
ORDER BY total_sales DESC
```

**Sample Data:**
```
category: Electronics
total_sales: 500000.00
transaction_count: 1200
avg_order_value: 416.67
unique_customers: 450
avg_rating: 4.3
```

---

## 📊 Data Quality Metrics

### Quality Scores by Layer

| Layer | Metric | Threshold | Current |
|-------|--------|-----------|---------|
| Bronze | Null %age | <5% | 3.2% |
| Silver | Invalid Records | <1% | 0.8% |
| Gold | Missing Data | <0.1% | 0.0% |

### Data Lineage

```
Bronze → Silver → Gold
   ↓        ↓        ↓
 Raw     Cleaned   Aggregated
```

---

## 🔍 Key Relationships

```
silver_customers (1) ──── (N) silver_orders
                                    │
                                    ├─→ (N) silver_products
```

---

## 📝 Notes

- All timestamps are in UTC
- All currency is normalized to USD (conversion happens in data prep)
- Dates are in YYYY-MM-DD format (ISO 8601)
- Decimal precision: (18,2) for currency, (3,2) for ratings

---

**Last Updated:** May 2026
