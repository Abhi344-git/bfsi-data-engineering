/* ============================================================
   STEP 1: SUSPEND PARENT TASK
   ============================================================ */

ALTER TASK APBB_BANK.GOLD.TSK_CBS SUSPEND;


/* ============================================================
   STEP 2: CREATE QUARANTINE STREAM
   ============================================================ */

CREATE OR REPLACE STREAM
    APBB_BANK.INTERMEDIATE.STR_CBS_QUARANTINE

ON VIEW APBB_BANK.INTERMEDIATE.VW_CBS_VALIDATION

APPEND_ONLY = TRUE
SHOW_INITIAL_ROWS = TRUE;


/* ============================================================
   STEP 3: CREATE QUARANTINE TASK
   ============================================================ */

CREATE OR REPLACE TASK
    APBB_BANK.GOLD.TSK_CBS_QUARANTINE

WAREHOUSE = COMPUTE_WH

AFTER APBB_BANK.GOLD.TSK_CBS

WHEN SYSTEM$STREAM_HAS_DATA(
    'APBB_BANK.INTERMEDIATE.STR_CBS_QUARANTINE'
)

AS

MERGE INTO
    APBB_BANK.QURANTINE.CBS_TRANSACTION_QUARANTINE T

USING
(
    SELECT
        S.*,

        /* Stream Metadata */
        METADATA$ACTION
            AS STREAM_ACTION,

        METADATA$ISUPDATE
            AS STREAM_ISUPDATE,

        METADATA$ROW_ID
            AS STREAM_ROW_ID,

        /* Quarantine Processing Metadata */
        CURRENT_TIMESTAMP()
            AS QUARANTINE_PROCESSED_AT,

        /* Manual Reprocessing Columns */
        'PENDING'
            AS REPROCESS_STATUS,

        NULL::VARCHAR(64)
            AS REPROCESS_BATCH_ID

    FROM APBB_BANK.INTERMEDIATE.STR_CBS_QUARANTINE S

    WHERE LOWER(S.STATUS_RECORD) = 'invalid'
      AND METADATA$ACTION = 'INSERT'

    QUALIFY ROW_NUMBER() OVER
    (
        PARTITION BY METADATA$ROW_ID
        ORDER BY S.SYS_INGESTED_AT DESC NULLS LAST
    ) = 1

) S

ON T.STREAM_ROW_ID = S.STREAM_ROW_ID

WHEN NOT MATCHED THEN

    INSERT ALL BY NAME;


/* ============================================================
   STEP 4: RESUME QUARANTINE TASK
   ============================================================ */

ALTER TASK
    APBB_BANK.GOLD.TSK_CBS_QUARANTINE
RESUME;


/* ============================================================
   STEP 5: RESUME PARENT TASK
   ============================================================ */

ALTER TASK
    APBB_BANK.GOLD.TSK_CBS
RESUME;


/* ============================================================
   STEP 6: VERIFY TASK STATUS
   ============================================================ */

SHOW TASKS LIKE 'TSK_CBS_QUARANTINE'
IN SCHEMA APBB_BANK.GOLD;


/* ============================================================
   STEP 7: VERIFY QUARANTINE DATA
   ============================================================ */

SELECT
    TRANSACTION_ID,

    ORIGINAL_RECORD:TRANSACTION_TS::STRING
        AS ORIGINAL_TRANSACTION_TS,
    TRANSACTION_TS,

    ORIGINAL_RECORD:VALUE_DATE::STRING
        AS ORIGINAL_VALUE_DATE,
    VALUE_DATE,

    ORIGINAL_RECORD:AMOUNT::STRING
        AS ORIGINAL_AMOUNT,
    AMOUNT,

    ORIGINAL_RECORD:DEBIT_CREDIT::STRING
        AS ORIGINAL_DEBIT_CREDIT,
    DEBIT_CREDIT,

    ORIGINAL_RECORD:STATUS::STRING
        AS ORIGINAL_STATUS,
    STATUS,

    ORIGINAL_RECORD:ACCOUNT_ID::STRING
        AS ORIGINAL_ACCOUNT_ID,
    ACCOUNT_ID,

    VALIDATION_ERROR,
    SYS_VALIDATION_ERROR_COUNT,
    STATUS_RECORD,

    /* Stream Metadata */
    STREAM_ACTION,
    STREAM_ISUPDATE,
    STREAM_ROW_ID,

    /* Quarantine Processing */
    QUARANTINE_PROCESSED_AT,

    /* Reprocessing Metadata */
    REPROCESS_STATUS,
    REPROCESS_BATCH_ID

FROM APBB_BANK.QURANTINE.CBS_TRANSACTION_QUARANTINE

ORDER BY QUARANTINE_PROCESSED_AT DESC;


/* ============================================================
   STEP 8: VALIDATE QUARANTINE RECORD COUNTS
   ============================================================ */

SELECT
    STATUS_RECORD,
    COUNT(*) AS TOTAL_RECORDS

FROM APBB_BANK.QURANTINE.CBS_TRANSACTION_QUARANTINE

GROUP BY STATUS_RECORD;


/* ============================================================
   STEP 9: VALIDATE STREAM METADATA
   ============================================================ */

SELECT
    STREAM_ACTION,
    STREAM_ISUPDATE,
    COUNT(*) AS TOTAL_RECORDS

FROM APBB_BANK.QURANTINE.CBS_TRANSACTION_QUARANTINE

GROUP BY
    STREAM_ACTION,
    STREAM_ISUPDATE;


/* ============================================================
   STEP 10: VALIDATE REPROCESSING STATUS
   ============================================================ */

SELECT
    REPROCESS_STATUS,
    COUNT(*) AS TOTAL_RECORDS

FROM APBB_BANK.QURANTINE.CBS_TRANSACTION_QUARANTINE

GROUP BY REPROCESS_STATUS;


/* ============================================================
   STEP 11: CHECK TASK EXECUTION HISTORY
   ============================================================ */

SELECT
    NAME,
    STATE,
    SCHEDULED_TIME,
    QUERY_START_TIME,
    COMPLETED_TIME,
    ERROR_CODE,
    ERROR_MESSAGE

FROM TABLE
(
    APBB_BANK.INFORMATION_SCHEMA.TASK_HISTORY
    (
        TASK_NAME => 'TSK_CBS_QUARANTINE',
        RESULT_LIMIT => 20
    )
)

ORDER BY SCHEDULED_TIME DESC;


/* ============================================================
   STEP 12: CHECK STREAM PENDING DATA
   ============================================================ */

SELECT
    SYSTEM$STREAM_HAS_DATA(
        'APBB_BANK.INTERMEDIATE.STR_CBS_QUARANTINE'
    ) AS STREAM_HAS_DATA;