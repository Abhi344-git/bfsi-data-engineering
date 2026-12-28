-- 1. Create Branch Dynamic Table
CREATE OR REPLACE DYNAMIC TABLE APBB_BANK.GOLD.DT_DIM_BRANCH
TARGET_LAG = '1 MINUTE'
WAREHOUSE = COMPUTE_WH
REFRESH_MODE = INCREMENTAL
AS
SELECT
    SHA2(
        UPPER(TRIM(branch_code)) || '|' ||
        UPPER(TRIM(branch_ifsc)), 256
    ) AS branch_sk,
    UPPER(TRIM(branch_code)) AS branch_code,
    branch_name,
    UPPER(TRIM(branch_ifsc)) AS branch_ifsc,
    branch_city,
    branch_state,
    branch_region,
    sys_batch_id,
    sys_source_system,
    sys_ingested_at
FROM APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL
WHERE NULLIF(TRIM(branch_code), '') IS NOT NULL
AND NULLIF(TRIM(branch_ifsc), '') IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY
        UPPER(TRIM(branch_code)),
        UPPER(TRIM(branch_ifsc))
    ORDER BY
        transaction_ts DESC NULLS LAST,
        sys_ingested_at DESC NULLS LAST,
        transaction_id DESC NULLS LAST
) = 1;

-- 2. Validate Branch Dynamic Table
SELECT *
FROM APBB_BANK.GOLD.DT_DIM_BRANCH;

-- 3. Check Dynamic Table Status
SHOW DYNAMIC TABLES IN SCHEMA APBB_BANK.GOLD;