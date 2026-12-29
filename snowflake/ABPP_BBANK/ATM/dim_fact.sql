CREATE OR REPLACE DYNAMIC TABLE
APBB_BANK.GOLD.FACT_ATM_TRANSACTION
TARGET_LAG = '1 HOUR'
WAREHOUSE = COMPUTE_WH
AS
SELECT
    atm_txn_id,
    txn_ts,
    atm_id AS atm_key,
    atm_branch_code AS branch_key,
    card_id,
    account_id,
    customer_id,
    txn_type,
    amount,
    fee_amount,
    response_code,
    status,
    sys_batch_id,
    sys_ingested_at
FROM APBB_BANK.SILVER.ATM_TRANSACTION_WIDE_SIL
WHERE atm_txn_id IS NOT NULL;