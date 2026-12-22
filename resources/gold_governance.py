"""Gold filters and masks for the existing customer and sales governance model."""


REGIONAL_TABLES = (
    "dim_region", "dim_store", "fact_sales", "fact_returns", "fact_online_orders",
    "fact_inventory_events", "agg_revenue_region_month", "agg_returns_rate_month",
    "agg_top_stores", "agg_orders_per_minute",
)
PII_COLUMNS = ("first_name", "last_name", "email", "phone")
FINANCIAL_COLUMNS = (
    ("dim_product", "cost", "mask_fin_12"),
    ("fact_sales", "cost_amount", "mask_fin"),
    ("fact_sales", "gross_profit", "mask_fin"),
    ("fact_sales", "profit_margin_pct", "mask_pct"),
    ("fact_returns", "returned_cost", "mask_fin"),
    ("agg_revenue_region_month", "cost_amount", "mask_fin"),
    ("agg_revenue_region_month", "gross_profit", "mask_fin"),
    ("agg_revenue_region_month", "margin_pct", "mask_pct"),
    ("agg_profit_department_month", "cost_amount", "mask_fin"),
    ("agg_profit_department_month", "gross_profit", "mask_fin"),
    ("agg_profit_department_month", "margin_pct", "mask_pct"),
    ("agg_top_stores", "gross_profit", "mask_fin"),
    ("agg_top_stores", "margin_pct", "mask_pct"),
    ("agg_top_products", "gross_profit", "mask_fin"),
    ("agg_top_products", "margin_pct", "mask_pct"),
)


COLUMN_MASKS = tuple(("dim_customer", column, "mask_pii_str") for column in PII_COLUMNS) + FINANCIAL_COLUMNS


def gold_policy_attachments(tables):
    """Read existing filters and masks from Unity Catalog table metadata."""
    row_filters = {}
    column_masks = {}
    for table in tables:
        if table.row_filter:
            row_filters[table.name] = (table.row_filter.function_name, tuple(table.row_filter.input_column_names or ()))
        for column in table.columns or ():
            if column.mask:
                column_masks[table.name, column.name] = column.mask.function_name
    return row_filters, column_masks


def gold_policy_statements(catalog, runtime, *, existing_functions=(), existing_row_filters=None,
                           existing_column_masks=None):
    bootstrap = existing_row_filters is not None and existing_column_masks is not None
    if catalog not in ("maven_test", "maven_prod") and not (catalog == "maven_dev" and bootstrap):
        raise ValueError(f"Unsupported governance target: {catalog}")
    from uuid import UUID
    runtime = str(UUID(runtime))
    governance = f"{catalog}.governance"
    admin = "is_account_group_member('maven_admins')"
    pipeline = f"session_user() = '{runtime}'"
    finance = f"{pipeline} OR {admin} OR is_account_group_member('maven_executives') OR is_account_group_member('maven_engineers')"
    pii = f"{pipeline} OR {admin} OR is_account_group_member('maven_pii')"
    regions = (
        ("north_west", "region = 'North West'"),
        ("south_west", "region = 'South West'"),
        ("central_west", "region = 'Central West'"),
        ("mexico", "region LIKE 'Mexico%'"),
        ("canada", "region LIKE 'Canada%'"),
    )
    regional_access = " OR ".join(f"({expr} AND is_account_group_member('maven_region_{role}'))" for role, expr in regions)
    analyst = "is_account_group_member('maven_analysts')"
    row_access = f"COALESCE({finance} OR {analyst} OR {regional_access}, FALSE)"
    function_prefix = "CREATE FUNCTION IF NOT EXISTS" if bootstrap else "CREATE OR REPLACE FUNCTION"
    if catalog == "maven_dev":
        membership = " OR ".join(f"is_account_group_member('maven_region_{role}')" for role, _ in regions)
        row_access = (f"CASE WHEN {finance} THEN TRUE WHEN {membership} "
                      f"THEN COALESCE({regional_access}, FALSE) ELSE {analyst} END")
        pii = (f"{admin} OR is_account_group_member('maven_pii_readers') "
               "OR is_account_group_member('maven_pii_authorized') OR is_account_group_member('pii_readers')")

    if not bootstrap or "rls_sales_region" not in existing_functions:
        yield f"""{function_prefix} {governance}.rls_sales_region(region STRING)
        RETURNS BOOLEAN RETURN {row_access}"""
    if not bootstrap or "mask_pii_str" not in existing_functions:
        yield f"""{function_prefix} {governance}.mask_pii_str(val STRING)
        RETURNS STRING RETURN CASE WHEN val IS NULL OR {pii} THEN val ELSE 'MASKED' END"""
    for name, sql_type in (("mask_fin_12", "DECIMAL(12,2)"), ("mask_fin", "DECIMAL(18,2)"), ("mask_pct", "DECIMAL(6,2)")):
        if not bootstrap or name not in existing_functions:
            yield f"""{function_prefix} {governance}.{name}(val {sql_type})
            RETURNS {sql_type} RETURN IF({finance}, val, NULL)"""

    for table in REGIONAL_TABLES:
        if not bootstrap or table not in existing_row_filters:
            yield f"ALTER MATERIALIZED VIEW {catalog}.gold.{table} SET ROW FILTER {governance}.rls_sales_region ON (sales_region)"
    for table, column, function in COLUMN_MASKS:
        if not bootstrap or (table, column) not in existing_column_masks:
            yield f"ALTER MATERIALIZED VIEW {catalog}.gold.{table} ALTER COLUMN {column} SET MASK {governance}.{function}"


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Generate Gold policy SQL for a catalog administrator to review and apply.")
    parser.add_argument("catalog", choices=("maven_test", "maven_prod"))
    parser.add_argument("runtime", help="Databricks service principal application ID for this catalog")
    args = parser.parse_args()
    print(";\n\n".join(gold_policy_statements(args.catalog, args.runtime)) + ";")
