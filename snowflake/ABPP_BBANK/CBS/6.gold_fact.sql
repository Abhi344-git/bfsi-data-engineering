ALTER TABLE apbb_bank.gold.fact_cbs_transaction
ADD COLUMN IF NOT EXISTS customer_sk varchar(64);

ALTER TABLE apbb_bank.gold.fact_cbs_transaction
ADD COLUMN IF NOT EXISTS branch_sk varchar(64);

-- 2. Stream on Silver CBS Transaction Table
-- Note: Agar initial load pehle se Silver mein hai aur capture karna hai to SHOW_INITIAL_ROWS = TRUE rakho;
-- warna incremental changes ke liye FALSE rakho.
CREATE OR REPLACE TASK apbb_bank.gold.tsk_load_fact_cbs_transaction
    AFTER apbb_bank.gold.tsk_dim_branch, apbb_bank.gold.tsk_dim_customer_scd2
    WHEN SYSTEM$STREAM_HAS_DATA('apbb_bank.gold.stm_cbs_silver_to_gold_fact')
AS
INSERT INTO apbb_bank.gold.fact_cbs_transaction (
    transaction_id, transaction_ts, value_date, txn_type, debit_credit,
    amount, currency_code, channel_code, counterparty, description,
    reference_no, status, balance_after, source_sequence, fee_amount,
    tax_amount, customer_sk, branch_sk, customer_id, account_id,
    account_number_masked, account_type, account_status, account_open_date,
    product_code, product_name, product_category, product_type, branch_code,
    branch_name, branch_ifsc, branch_city, branch_state, branch_region,
    merchant_id, merchant_name, merchant_mcc, merchant_category, merchant_city,
    sys_batch_id, sys_source_system, sys_ingested_at, sys_updated_at
)
SELECT
    s.transaction_id,
    s.transaction_ts,
    s.value_date,
    s.txn_type,
    s.debit_credit,
    s.amount,
    s.currency_code,
    s.channel_code,
    s.counterparty,
    s.description,
    s.reference_no,
    s.status,
    s.balance_after,
    s.source_sequence,
    s.fee_amount,
    s.tax_amount,
    cust.customer_sk,
    br.branch_sk,
    s.customer_id,
    s.account_id,
    s.account_number_masked,
    s.account_type,
    s.account_status,
    s.account_open_date,
    s.product_code,
    s.product_name,
    s.product_category,
    s.product_type,
    s.branch_code,
    s.branch_name,
    s.branch_ifsc,
    s.branch_city,
    s.branch_state,
    s.branch_region,
    s.merchant_id,
    s.merchant_name,
    s.merchant_mcc,
    s.merchant_category,
    s.merchant_city,
    s.sys_batch_id,
    s.sys_source_system,
    s.sys_ingested_at,
    CURRENT_TIMESTAMP()::timestamp_ntz(3) AS sys_updated_at
FROM (
    SELECT *
    FROM apbb_bank.gold.stm_cbs_silver_to_gold_fact
    WHERE METADATA$ACTION = 'INSERT'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY transaction_id
        ORDER BY sys_updated_at DESC NULLS LAST, sys_ingested_at DESC NULLS LAST
    ) = 1
) s
LEFT JOIN apbb_bank.gold.dim_customer_scd2 cust
    ON s.customer_id = cust.customer_id
   AND COALESCE(cust.is_current, TRUE) = TRUE
LEFT JOIN apbb_bank.gold.dim_branch br
    ON s.branch_code = br.branch_code;

    alter task apbb_bank.gold.tsk_load_fact_cbs_transaction resume;