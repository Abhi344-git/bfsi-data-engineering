-- 1. Create Fact Dynamic Table
CREATE OR REPLACE DYNAMIC TABLE APBB_BANK.GOLD.DT_FACT_CUSTOMER_TRANSACTION
TARGET_LAG = DOWNSTREAM
WAREHOUSE = COMPUTE_WH
REFRESH_MODE = INCREMENTAL
AS
SELECT
    transaction_id,
    customer_id,
    account_id,
    transaction_ts,
    transaction_type,
    transaction_amount,
    transaction_status,
    sys_batch_id,
    sys_source_system,
    sys_ingested_at
FROM APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL
WHERE transaction_id IS NOT NULL;

-- 2. Create Customer Transaction Summary Dynamic Table
CREATE OR REPLACE DYNAMIC TABLE APBB_BANK.GOLD.DT_CUSTOMER_TRANSACTION_SUMMARY
TARGET_LAG = '1 MINUTE'
WAREHOUSE = COMPUTE_WH
REFRESH_MODE = INCREMENTAL
AS
SELECT
    customer_id,
    COUNT(transaction_id) AS TOTAL_TRANSACTIONS,
    SUM(transaction_amount) AS TOTAL_AMOUNT
FROM APBB_BANK.GOLD.DT_FACT_CUSTOMER_TRANSACTION
GROUP BY customer_id;

-- 3. Check Fact Dynamic Table
SELECT *
FROM APBB_BANK.GOLD.DT_FACT_CUSTOMER_TRANSACTION;

-- 4. Check Summary Dynamic Table
SELECT *
FROM APBB_BANK.GOLD.DT_CUSTOMER_TRANSACTION_SUMMARY;

-- 5. Check Dynamic Table Status
SHOW DYNAMIC TABLES IN SCHEMA APBB_BANK.GOLD;