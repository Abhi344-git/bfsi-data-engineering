-- 1. Suspend Root Task
ALTER TASK APBB_BANK.GOLD.TSK_CBS SUSPEND;

-- 2. Create Customer Stream
CREATE STREAM IF NOT EXISTS APBB_BANK.GOLD.STM_CBS_CUSTOMER_SCD2
ON TABLE APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL
SHOW_INITIAL_ROWS = TRUE;

-- 3. Create SCD2 Task
CREATE OR REPLACE TASK APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2
WAREHOUSE = COMPUTE_WH
AFTER APBB_BANK.GOLD.TSK_CBS_SILVER
WHEN SYSTEM$STREAM_HAS_DATA('APBB_BANK.GOLD.STM_CBS_CUSTOMER_SCD2')
AS
MERGE INTO APBB_BANK.GOLD.DIM_CUSTOMER_SCD2 AS TARGET
USING (
WITH SOURCE_CUSTOMER AS (
SELECT *,
transaction_ts::TIMESTAMP_NTZ(3) AS effective_from,
MD5(TO_JSON(ARRAY_CONSTRUCT(
customer_name, customer_gender, customer_dob,
customer_pan_masked, customer_occupation,
customer_annual_income, customer_segment,
customer_risk_rating, customer_kyc_status,
customer_mobile, customer_email,
customer_address_line1, customer_city,
customer_state, customer_postal_code, customer_since
))) AS attr_hash,
METADATA$ACTION AS STREAM_ACTION,
METADATA$ISUPDATE AS STREAM_ISUPDATE,
METADATA$ROW_ID AS STREAM_ROW_ID
FROM APBB_BANK.GOLD.STM_CBS_CUSTOMER_SCD2
WHERE METADATA$ACTION = 'INSERT'
AND customer_id IS NOT NULL
AND transaction_ts IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
PARTITION BY customer_id, transaction_ts::TIMESTAMP_NTZ(3)
ORDER BY sys_ingested_at DESC NULLS LAST, transaction_id DESC
) = 1
),
CURRENT_CUSTOMER AS (
SELECT customer_id, customer_sk, valid_from, attr_hash
FROM APBB_BANK.GOLD.DIM_CUSTOMER_SCD2
WHERE is_active = TRUE
),
CUSTOMER_TIMELINE AS (
SELECT customer_id, valid_from AS effective_from,
attr_hash, FALSE AS is_source
FROM CURRENT_CUSTOMER
UNION ALL
SELECT customer_id, effective_from, attr_hash, TRUE
FROM SOURCE_CUSTOMER
WHERE effective_from > '1900-01-01'::TIMESTAMP_NTZ
AND (customer_id, effective_from) NOT IN (
SELECT customer_id, valid_from FROM CURRENT_CUSTOMER
)
),
CHANGED_CUSTOMER AS (
SELECT *
FROM (
SELECT *,
LAG(attr_hash) OVER (
PARTITION BY customer_id ORDER BY effective_from
) AS previous_hash
FROM CUSTOMER_TIMELINE
)
WHERE is_source = TRUE
AND attr_hash IS DISTINCT FROM previous_hash
),
CUSTOMER_HISTORY AS (
SELECT SOURCE_CUSTOMER.*,
LEAD(CHANGED_CUSTOMER.effective_from) OVER (
PARTITION BY CHANGED_CUSTOMER.customer_id
ORDER BY CHANGED_CUSTOMER.effective_from
) AS next_valid_from
FROM CHANGED_CUSTOMER
JOIN SOURCE_CUSTOMER
ON SOURCE_CUSTOMER.customer_id = CHANGED_CUSTOMER.customer_id
AND SOURCE_CUSTOMER.effective_from = CHANGED_CUSTOMER.effective_from
),
MERGE_SOURCE AS (
SELECT CUSTOMER_HISTORY.*,
CURRENT_CUSTOMER.customer_sk AS merge_key,
'UPDATE' AS merge_action
FROM CUSTOMER_HISTORY
JOIN CURRENT_CUSTOMER
ON CUSTOMER_HISTORY.customer_id = CURRENT_CUSTOMER.customer_id
QUALIFY ROW_NUMBER() OVER (
PARTITION BY CUSTOMER_HISTORY.customer_id
ORDER BY CUSTOMER_HISTORY.effective_from
) = 1

UNION ALL

SELECT CUSTOMER_HISTORY.*,
SHA2(CONCAT_WS('|', CUSTOMER_HISTORY.customer_id,
CUSTOMER_HISTORY.attr_hash,
TO_VARCHAR(CUSTOMER_HISTORY.effective_from)), 256),
'INSERT'
FROM CUSTOMER_HISTORY
)
SELECT * FROM MERGE_SOURCE
) AS SOURCE
ON TARGET.customer_sk = SOURCE.merge_key

-- 4. Close Previous Version
WHEN MATCHED AND SOURCE.merge_action = 'UPDATE'
AND TARGET.is_active = TRUE
THEN UPDATE SET
TARGET.valid_to = SOURCE.effective_from,
TARGET.is_active = FALSE,
TARGET.sys_updated_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ(3)

-- 5. Insert New Version
WHEN NOT MATCHED AND SOURCE.merge_action = 'INSERT'
THEN INSERT (
customer_sk, customer_id, customer_name, customer_gender,
customer_dob, customer_pan_masked, customer_occupation,
customer_annual_income, customer_segment, customer_risk_rating,
customer_kyc_status, customer_mobile, customer_email,
customer_address_line1, customer_city, customer_state,
customer_postal_code, customer_since, attr_hash,
valid_from, valid_to, is_active,
STREAM_ACTION, STREAM_ISUPDATE, STREAM_ROW_ID,
sys_batch_id, sys_source_system, sys_ingested_at, sys_updated_at
)
VALUES (
SOURCE.merge_key, SOURCE.customer_id, SOURCE.customer_name,
SOURCE.customer_gender, SOURCE.customer_dob,
SOURCE.customer_pan_masked, SOURCE.customer_occupation,
SOURCE.customer_annual_income, SOURCE.customer_segment,
SOURCE.customer_risk_rating, SOURCE.customer_kyc_status,
SOURCE.customer_mobile, SOURCE.customer_email,
SOURCE.customer_address_line1, SOURCE.customer_city,
SOURCE.customer_state, SOURCE.customer_postal_code,
SOURCE.customer_since, SOURCE.attr_hash,
SOURCE.effective_from,
COALESCE(SOURCE.next_valid_from,
'9999-12-31 23:59:59.999'::TIMESTAMP_NTZ(3)),
SOURCE.next_valid_from IS NULL,
SOURCE.STREAM_ACTION, SOURCE.STREAM_ISUPDATE,
SOURCE.STREAM_ROW_ID, SOURCE.sys_batch_id,
SOURCE.sys_source_system, SOURCE.sys_ingested_at,
CURRENT_TIMESTAMP()::TIMESTAMP_NTZ(3)
);

-- 6. Resume Root Task
ALTER TASK APBB_BANK.GOLD.TSK_CBS RESUME;

-- 7. Validate SCD2
SELECT customer_id, customer_name, customer_sk,
valid_from, valid_to, is_active
FROM APBB_BANK.GOLD.DIM_CUSTOMER_SCD2
ORDER BY customer_id, valid_from;

-- 8. Check Duplicate Active Records
SELECT customer_id, COUNT(*) AS active_count
FROM APBB_BANK.GOLD.DIM_CUSTOMER_SCD2
WHERE is_active = TRUE
GROUP BY customer_id
HAVING COUNT(*) > 1;
