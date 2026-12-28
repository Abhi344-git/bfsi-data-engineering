-- Suspend Parent Task
--ALTER TASK APBB_BANK.GOLD.TSK_CBS SUSPEND;

-- Create Quarantine Stream
CREATE OR REPLACE STREAM APBB_BANK.INTERMEDIATE.STR_CBS_QUARANTINE
ON VIEW APBB_BANK.INTERMEDIATE.VW_CBS_VALIDATION
APPEND_ONLY = TRUE SHOW_INITIAL_ROWS = TRUE;

-- Create Quarantine Task
CREATE OR REPLACE TASK APBB_BANK.GOLD.TSK_CBS_QUARANTINE
WAREHOUSE = COMPUTE_WH
AFTER APBB_BANK.GOLD.TSK_CBS
WHEN SYSTEM$STREAM_HAS_DATA('APBB_BANK.INTERMEDIATE.STR_CBS_QUARANTINE')
AS
MERGE INTO APBB_BANK.QURANTINE.CBS_TRANSACTION_QUARANTINE T
USING (
SELECT *,METADATA$ACTION AS STREAM_ACTION,
        METADATA$ISUPDATE AS STREAM_ISUPDATE,
        METADATA$ROW_ID AS STREAM_ROW_ID, CURRENT_TIMESTAMP() AS quarantine_processed_at
FROM APBB_BANK.INTERMEDIATE.STR_CBS_QUARANTINE
WHERE status_record = 'invalid'
QUALIFY ROW_NUMBER() OVER (
PARTITION BY COALESCE(sys_record_hash, METADATA$ROW_ID)
ORDER BY sys_ingested_at DESC NULLS LAST) = 1
) S
ON COALESCE(T.sys_record_hash, T.METADATA$ROW_ID) =
COALESCE(S.sys_record_hash, S.METADATA$ROW_ID)
WHEN NOT MATCHED THEN INSERT ALL BY NAME;

-- Resume Quarantine Task
ALTER TASK APBB_BANK.GOLD.TSK_CBS_QUARANTINE RESUME;

-- Resume Parent Task
ALTER TASK APBB_BANK.GOLD.TSK_CBS RESUME;


--========================================
---to check the data and copare
--=======================================

SELECT transaction_id,
original_record:TRANSACTION_TS::STRING AS original_transaction_ts, transaction_ts,
original_record:AMOUNT::STRING AS original_amount, amount,
original_record:DEBIT_CREDIT::STRING AS original_debit_credit, debit_credit,
original_record:STATUS::STRING AS original_status, status,
original_record:ACCOUNT_ID::STRING AS original_account_id, account_id,
validation_error, sys_validation_error_count, status_record
FROM APBB_BANK.QURANTINE.CBS_TRANSACTION_QUARANTINE;