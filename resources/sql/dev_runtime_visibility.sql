-- Administrator migration for existing DEV policies. Run after the original
-- governance setup if it is reapplied. No job task can grant itself access.
-- Only the DEV pipeline identity needs these inputs to compute regional facts,
-- product costs and aggregate profit. The PII and margin masks stay unchanged.
CREATE OR REPLACE FUNCTION maven_dev.governance.rls_sales_region(region STRING)
RETURNS BOOLEAN
COMMENT 'DEV processing identity and authorized Maven groups. Default deny for other users.'
RETURN (
  session_user() = 'e231da3c-411f-4e1a-81e7-21eb07daddf2'
  OR is_account_group_member('maven_admins')
  OR is_account_group_member('maven_engineers')
  OR is_account_group_member('maven_executives')
  OR is_account_group_member('maven_analysts')
  OR (region = 'North West'   AND is_account_group_member('maven_region_north_west'))
  OR (region = 'South West'   AND is_account_group_member('maven_region_south_west'))
  OR (region = 'Central West' AND is_account_group_member('maven_region_central_west'))
  OR (region LIKE 'Mexico%'   AND is_account_group_member('maven_region_mexico'))
  OR (region LIKE 'Canada%'   AND is_account_group_member('maven_region_canada'))
);

CREATE OR REPLACE FUNCTION maven_dev.governance.mask_fin_12(val DECIMAL(12,2))
RETURNS DECIMAL(12,2)
COMMENT 'Product cost for the DEV processing identity and authorized Maven groups.'
RETURN CASE
  WHEN session_user() = 'e231da3c-411f-4e1a-81e7-21eb07daddf2'
    OR is_account_group_member('maven_admins')
    OR is_account_group_member('maven_engineers')
    OR is_account_group_member('maven_executives') THEN val
  ELSE NULL
END;

CREATE OR REPLACE FUNCTION maven_dev.governance.mask_fin(val DECIMAL(18,2))
RETURNS DECIMAL(18,2)
COMMENT 'Cost and profit for the DEV processing identity and authorized Maven groups.'
RETURN CASE
  WHEN session_user() = 'e231da3c-411f-4e1a-81e7-21eb07daddf2'
    OR is_account_group_member('maven_admins')
    OR is_account_group_member('maven_engineers')
    OR is_account_group_member('maven_executives') THEN val
  ELSE NULL
END;
