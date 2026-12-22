-- Run as a TEST catalog administrator before sharing the dashboard.
CREATE OR REPLACE VIEW maven_test.gold.v_regional_fact_sales AS
SELECT sales_region, date_key, store_sk, product_sk, customer_sk, net_sales,
       CASE WHEN is_account_group_member('maven_region_south_west') THEN NULL
            ELSE gross_profit END AS gross_profit,
       quantity
FROM maven_test.gold.fact_sales
WHERE NOT is_account_group_member('maven_region_south_west') OR sales_region = 'South West';

CREATE OR REPLACE VIEW maven_test.gold.v_regional_fact_returns AS
SELECT sales_region, date_key, store_sk, product_sk, returned_qty, returned_value, return_reason
FROM maven_test.gold.fact_returns
WHERE NOT is_account_group_member('maven_region_south_west') OR sales_region = 'South West';

CREATE OR REPLACE VIEW maven_test.gold.v_regional_fact_online_orders AS
SELECT sales_region, event_ts, store_sk, order_status, payment_method, net_order_value
FROM maven_test.gold.fact_online_orders
WHERE NOT is_account_group_member('maven_region_south_west') OR sales_region = 'South West';

CREATE OR REPLACE VIEW maven_test.gold.v_regional_fact_inventory_events AS
SELECT sales_region, event_ts, store_sk, event_type, quantity_delta
FROM maven_test.gold.fact_inventory_events
WHERE NOT is_account_group_member('maven_region_south_west') OR sales_region = 'South West';

CREATE OR REPLACE VIEW maven_test.gold.v_regional_dim_store AS
SELECT store_sk, store_type, store_name, store_city, store_state
FROM maven_test.gold.dim_store
WHERE NOT is_account_group_member('maven_region_south_west') OR sales_region = 'South West';

CREATE OR REPLACE VIEW maven_test.gold.v_regional_dim_product AS
SELECT product_sk, product_id, department, brand, name
FROM maven_test.gold.dim_product;

CREATE OR REPLACE VIEW maven_test.gold.v_regional_dim_customer AS
SELECT customer_sk, customer_id, loyalty_tier
FROM maven_test.gold.dim_customer AS customer
WHERE EXISTS (
  SELECT 1
  FROM maven_test.gold.fact_sales AS sales
  WHERE sales.customer_sk = customer.customer_sk
    AND (NOT is_account_group_member('maven_region_south_west') OR sales.sales_region = 'South West')
);

-- Share only the views with the existing TEST dashboard persona.
GRANT USE CATALOG ON CATALOG maven_test TO `maven_region_south_west`;
GRANT USE SCHEMA ON SCHEMA maven_test.gold TO `maven_region_south_west`;
GRANT SELECT ON VIEW maven_test.gold.v_regional_fact_sales TO `maven_region_south_west`;
GRANT SELECT ON VIEW maven_test.gold.v_regional_fact_returns TO `maven_region_south_west`;
GRANT SELECT ON VIEW maven_test.gold.v_regional_fact_online_orders TO `maven_region_south_west`;
GRANT SELECT ON VIEW maven_test.gold.v_regional_fact_inventory_events TO `maven_region_south_west`;
GRANT SELECT ON VIEW maven_test.gold.v_regional_dim_store TO `maven_region_south_west`;
GRANT SELECT ON VIEW maven_test.gold.v_regional_dim_product TO `maven_region_south_west`;
GRANT SELECT ON VIEW maven_test.gold.v_regional_dim_customer TO `maven_region_south_west`;
