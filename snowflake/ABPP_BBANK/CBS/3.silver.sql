-- 1. Enable Change Tracking
ALTER TABLE APBB_BANK.BRONZE.CBS_TRANSACTION_WIDE
SET CHANGE_TRACKING = TRUE;

ALTER VIEW APBB_BANK.INTERMEDIATE.VW_CBS_VALIDATION
SET CHANGE_TRACKING = TRUE;

-- 2. Suspend Parent Task
ALTER TASK APBB_BANK.GOLD.TSK_CBS SUSPEND;

-- 3. Create Silver Stream
CREATE OR REPLACE STREAM APBB_BANK.INTERMEDIATE.STR_CBS_SILVER
ON VIEW APBB_BANK.INTERMEDIATE.VW_CBS_VALIDATION
APPEND_ONLY = FALSE
SHOW_INITIAL_ROWS = TRUE;

-- 4. Create Silver Task
CREATE OR REPLACE TASK APBB_BANK.GOLD.TSK_CBS_SILVER
WAREHOUSE = COMPUTE_WH
AFTER APBB_BANK.GOLD.TSK_CBS
WHEN SYSTEM$STREAM_HAS_DATA(
    'APBB_BANK.INTERMEDIATE.STR_CBS_SILVER'
)
AS
MERGE INTO APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL T
USING (
    SELECT
        * EXCLUDE (
            original_record,
            validation_errors,
            validation_error,
            METADATA$ACTION,
            METADATA$ISUPDATE,
            METADATA$ROW_ID
        ),

        METADATA$ACTION AS STREAM_ACTION,
        METADATA$ISUPDATE AS STREAM_ISUPDATE,
        METADATA$ROW_ID AS STREAM_ROW_ID,

        CURRENT_TIMESTAMP() AS sys_processed_at,
        CURRENT_USER() AS sys_processed_by,
        CURRENT_ROLE() AS sys_processed_role,
        CURRENT_WAREHOUSE() AS sys_warehouse,
        'TSK_CBS_SILVER' AS sys_task_name,
        NULL::VARCHAR AS sys_task_run_id,
        CURRENT_TIMESTAMP() AS sys_scheduled_at

    FROM APBB_BANK.INTERMEDIATE.STR_CBS_SILVER

    WHERE (
        METADATA$ACTION = 'INSERT'
        AND status_record = 'valid'
    )
    OR (
        METADATA$ACTION = 'DELETE'
        AND METADATA$ISUPDATE = FALSE
    )

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY transaction_id
        ORDER BY
            CASE
                WHEN METADATA$ACTION = 'INSERT' THEN 1
                ELSE 2
            END,
            transaction_ts DESC,
            sys_ingested_at DESC NULLS LAST
    ) = 1

) S

ON T.transaction_id = S.transaction_id

WHEN MATCHED
    AND S.STREAM_ACTION = 'DELETE'
    AND S.STREAM_ISUPDATE = FALSE
THEN DELETE

WHEN MATCHED
    AND S.STREAM_ACTION = 'INSERT'
    AND (
        T.transaction_ts IS NULL
        OR S.transaction_ts >= T.transaction_ts
    )
THEN UPDATE ALL BY NAME

WHEN NOT MATCHED
    AND S.STREAM_ACTION = 'INSERT'
THEN INSERT ALL BY NAME;

-- 5. Resume Silver Task
ALTER TASK APBB_BANK.GOLD.TSK_CBS_SILVER RESUME;

-- Parent task remains suspended until Quarantine setup is complete
-- ALTER TASK APBB_BANK.GOLD.TSK_CBS RESUME;