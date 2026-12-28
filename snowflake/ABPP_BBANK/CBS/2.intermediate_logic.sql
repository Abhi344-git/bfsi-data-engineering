CREATE SCHEMA IF NOT EXISTS APBB_BANK.INTERMEDIATE;

CREATE OR REPLACE VIEW APBB_BANK.INTERMEDIATE.VW_CBS_VALIDATION AS
WITH cleaned AS (
    SELECT
        OBJECT_CONSTRUCT_KEEP_NULL(*) AS original_record,

        -- Transaction Details
        NULLIF(TRIM(transaction_id::STRING),'') AS transaction_id,
        TRY_TO_TIMESTAMP_NTZ(TRIM(transaction_ts::STRING)) AS transaction_ts,
        TRY_TO_DATE(TRIM(value_date::STRING)) AS value_date,
        NULLIF(UPPER(TRIM(txn_type::STRING)),'') AS txn_type,
        NULLIF(UPPER(TRIM(debit_credit::STRING)),'') AS debit_credit,
        TRY_TO_DECIMAL(TRIM(amount::STRING),19,6) AS amount,
        NULLIF(UPPER(TRIM(currency_code::STRING)),'') AS currency_code,
        NULLIF(UPPER(TRIM(channel_code::STRING)),'') AS channel_code,
        NULLIF(TRIM(counterparty::STRING),'') AS counterparty,
        NULLIF(TRIM(description::STRING),'') AS description,
        NULLIF(TRIM(reference_no::STRING),'') AS reference_no,
        NULLIF(UPPER(TRIM(status::STRING)),'') AS status,
        TRY_TO_DECIMAL(TRIM(balance_after::STRING),19,6) AS balance_after,
        TRY_TO_NUMBER(TRIM(source_sequence::STRING),38,0) AS source_sequence,
        TRY_TO_DECIMAL(TRIM(fee_amount::STRING),19,6) AS fee_amount,
        TRY_TO_DECIMAL(TRIM(tax_amount::STRING),19,6) AS tax_amount,

        -- Account Details
        NULLIF(TRIM(account_id::STRING),'') AS account_id,
        NULLIF(TRIM(account_number_masked::STRING),'') AS account_number_masked,
        NULLIF(INITCAP(TRIM(account_type::STRING)),'') AS account_type,
        NULLIF(INITCAP(TRIM(account_status::STRING)),'') AS account_status,
        TRY_TO_DATE(TRIM(account_open_date::STRING)) AS account_open_date,

        -- Product Details
        NULLIF(UPPER(TRIM(product_code::STRING)),'') AS product_code,
        NULLIF(INITCAP(TRIM(product_name::STRING)),'') AS product_name,
        NULLIF(INITCAP(TRIM(product_category::STRING)),'') AS product_category,
        NULLIF(INITCAP(TRIM(product_type::STRING)),'') AS product_type,

        -- Branch Details
        NULLIF(UPPER(TRIM(branch_code::STRING)),'') AS branch_code,
        NULLIF(INITCAP(TRIM(branch_name::STRING)),'') AS branch_name,
        NULLIF(UPPER(TRIM(branch_ifsc::STRING)),'') AS branch_ifsc,
        NULLIF(INITCAP(TRIM(branch_city::STRING)),'') AS branch_city,
        NULLIF(UPPER(TRIM(branch_state::STRING)),'') AS branch_state,
        NULLIF(INITCAP(TRIM(branch_region::STRING)),'') AS branch_region,

        -- Customer Details
        NULLIF(TRIM(customer_id::STRING),'') AS customer_id,
        NULLIF(INITCAP(TRIM(customer_name::STRING)),'') AS customer_name,
        NULLIF(UPPER(TRIM(customer_gender::STRING)),'') AS customer_gender,
        TRY_TO_DATE(TRIM(customer_dob::STRING)) AS customer_dob,
        NULLIF(UPPER(TRIM(customer_pan_masked::STRING)),'') AS customer_pan_masked,
        NULLIF(INITCAP(TRIM(customer_occupation::STRING)),'') AS customer_occupation,
        TRY_TO_DECIMAL(TRIM(customer_annual_income::STRING),19,6) AS customer_annual_income,
        NULLIF(UPPER(TRIM(customer_segment::STRING)),'') AS customer_segment,
        NULLIF(UPPER(TRIM(customer_risk_rating::STRING)),'') AS customer_risk_rating,
        NULLIF(UPPER(TRIM(customer_kyc_status::STRING)),'') AS customer_kyc_status,
        NULLIF(TRIM(customer_mobile::STRING),'') AS customer_mobile,
        NULLIF(LOWER(TRIM(customer_email::STRING)),'') AS customer_email,
        NULLIF(TRIM(customer_address_line1::STRING),'') AS customer_address_line1,
        NULLIF(INITCAP(TRIM(customer_city::STRING)),'') AS customer_city,
        NULLIF(UPPER(TRIM(customer_state::STRING)),'') AS customer_state,
        NULLIF(TRIM(customer_postal_code::STRING),'') AS customer_postal_code,
        TRY_TO_DATE(TRIM(customer_since::STRING)) AS customer_since,

        -- Merchant Details
        NULLIF(TRIM(merchant_id::STRING),'') AS merchant_id,
        NULLIF(INITCAP(TRIM(merchant_name::STRING)),'') AS merchant_name,
        NULLIF(TRIM(merchant_mcc::STRING),'') AS merchant_mcc,
        NULLIF(INITCAP(TRIM(merchant_category::STRING)),'') AS merchant_category,
        NULLIF(INITCAP(TRIM(merchant_city::STRING)),'') AS merchant_city,

        -- Bronze Metadata
        NULLIF(TRIM(sys_batch_id::STRING),'') AS sys_batch_id,
        NULLIF(TRIM(sys_source_system::STRING),'') AS sys_source_system,
        NULLIF(TRIM(sys_source_file_name::STRING),'') AS sys_source_file_name,
        NULLIF(TRIM(sys_record_hash::STRING),'') AS sys_record_hash,
        TRY_TO_TIMESTAMP_NTZ(TRIM(sys_ingested_at::STRING)) AS sys_ingested_at

    FROM APBB_BANK.BRONZE.CBS_TRANSACTION_WIDE
),

validated AS (
SELECT *,
CASE WHEN transaction_id IS NULL THEN 'missing transaction_id' END AS error_transaction_id,
CASE WHEN transaction_ts IS NULL THEN 'invalid transaction_ts' END AS error_transaction_ts,
CASE WHEN amount IS NULL THEN 'invalid amount' END AS error_amount,
CASE WHEN debit_credit IS NULL THEN 'missing debit_credit' END AS error_debit_credit,
CASE WHEN status IS NULL THEN 'missing status' END AS error_status,
CASE WHEN account_id IS NULL THEN 'missing account_id' END AS error_account_id
FROM cleaned
)
SELECT *,
CONCAT_WS(' | ', error_transaction_id, error_transaction_ts, error_amount, error_debit_credit, error_status, error_account_id) AS validation_error,
CASE WHEN transaction_id IS NULL OR transaction_ts IS NULL OR amount IS NULL OR debit_credit IS NULL OR status IS NULL OR account_id IS NULL THEN 'invalid' ELSE 'valid' END AS status_record,
'1.0' AS sys_validation_rule_version,
'APBB_BANK' AS sys_source_database,
'BRONZE' AS sys_source_schema,
'CBS_TRANSACTION_WIDE' AS sys_source_table,
'VW_CBS_VALIDATION' AS sys_validation_view
FROM validated;