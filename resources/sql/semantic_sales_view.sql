CREATE OR REPLACE VIEW __CATALOG__.gold.vw_semantic_sales_performance
COMMENT 'Req A58: Business-friendly semantic layer over Gold star schema minimizing source-system & surrogate-key terminology while inheriting Unity Catalog RLS and column masks.'
AS
SELECT
    d.date               AS transaction_date,
    d.year               AS calendar_year,
    d.quarter            AS calendar_quarter,
    d.month_name         AS calendar_month,
    d.year_month         AS year_month,
    d.is_weekend         AS is_weekend_purchase,
    st.sales_region      AS sales_region,
    r.sales_district     AS sales_district,
    st.store_name        AS store_name,
    st.store_type        AS store_format,
    st.store_city        AS store_city,
    st.store_country     AS store_country,
    p.brand              AS product_brand,
    p.name               AS product_name,
    p.department         AS department_name,
    p.product_family     AS product_family,
    c.loyalty_tier       AS customer_loyalty_tier,
    COALESCE(pr.promo_name, 'No Promotion') AS promotion_campaign,
    fs.channel           AS sales_channel,
    fs.payment_method    AS payment_method,
    fs.quantity          AS units_sold,
    fs.gross_sales       AS gross_revenue,
    fs.discount_amount   AS promotional_discount,
    fs.net_sales         AS net_revenue,
    fs.cost_amount       AS cost_of_goods_sold,
    fs.gross_profit      AS gross_profit,
    fs.profit_margin_pct AS profit_margin_percent
FROM __CATALOG__.gold.fact_sales fs
JOIN __CATALOG__.gold.dim_date d       ON fs.date_key    = d.date_key
JOIN __CATALOG__.gold.dim_store st     ON fs.store_sk    = st.store_sk
LEFT JOIN __CATALOG__.gold.dim_region r ON st.region_sk  = r.region_sk
JOIN __CATALOG__.gold.dim_product p    ON fs.product_sk  = p.product_sk
LEFT JOIN __CATALOG__.gold.dim_customer c   ON fs.customer_sk  = c.customer_sk
LEFT JOIN __CATALOG__.gold.dim_promotion pr ON fs.promotion_sk = pr.promotion_sk
