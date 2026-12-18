# Databricks notebook source
dbutils.widgets.text("catalog", "maven_dev")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog in ("maven_dev", "maven_test", "maven_prod")
tables = {
    "bronze": ["csv_transactions", "csv_returns", "csv_calendar", "csv_stores", "csv_regions",
               "csv_promotions", "csv_product_family_map", "json_order_amendments", "mongo_customers",
               "mongo_products", "kafka_online_orders", "kafka_inventory_events"],
    "silver": ["calendar", "product_family_map", "regions", "stores", "promotions", "customers_scd2",
               "products", "sales_transactions", "returns", "order_events", "order_headers", "order_lines",
               "order_promos", "inventory_events", "quarantine_bad_records"],
    "gold": ["dim_date", "dim_region", "dim_store", "dim_product", "dim_promotion", "dim_customer",
             "fact_sales", "fact_returns", "fact_online_orders", "fact_online_order_lines",
             "bridge_order_promotions", "fact_inventory_events", "agg_revenue_region_month",
             "agg_profit_department_month", "agg_returns_rate_month", "agg_top_stores", "agg_top_products",
             "agg_customer_loyalty", "agg_orders_per_minute", "agg_product_affinity", "agg_customer_rfm_segments"],
}
missing = [f"{catalog}.{schema}.{table}" for schema, names in tables.items() for table in names
           if not spark.catalog.tableExists(f"{catalog}.{schema}.{table}")]
assert not missing, f"Missing medallion objects: {missing}"
assert spark.table(f"{catalog}.gold.fact_sales").limit(1).count() > 0, "Gold sales has no data"
duplicates = spark.sql(f"""
SELECT customer_id FROM {catalog}.silver.customers_scd2
WHERE __END_AT IS NULL GROUP BY customer_id HAVING COUNT(*) > 1
""").count()
assert duplicates == 0, "Multiple active customer SCD2 versions"
invalid_prices = spark.sql(f"""
SELECT COUNT(*) AS n FROM {catalog}.silver.products WHERE retail_price IS NULL OR retail_price <= 0
""").first()["n"]
assert invalid_prices == 0, "Invalid trusted product prices"
print(f"[PASS] 48 medallion objects, nonempty sales, SCD2 uniqueness and product prices in {catalog}.")
