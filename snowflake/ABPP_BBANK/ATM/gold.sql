CREATE OR REPLACE DYNAMIC TABLE
APBB_BANK.GOLD.DIM_ATM
TARGET_LAG = '1 HOUR'
WAREHOUSE = COMPUTE_WH
AS
SELECT
    atm_id AS atm_key,
    atm_id,
    atm_location_name,
    atm_city,
    atm_state,
    atm_latitude,
    atm_longitude,
    atm_cash_capacity,
    atm_status,
    atm_branch_code,
    atm_branch_name,
    sys_ingested_at
FROM APBB_BANK.SILVER.ATM_TRANSACTION_WIDE_SIL
WHERE atm_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY atm_id
    ORDER BY txn_ts DESC, sys_ingested_at DESC
) = 1;