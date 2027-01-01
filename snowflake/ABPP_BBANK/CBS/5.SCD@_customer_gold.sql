-- ============================================================
-- CUSTOMER SCD TYPE 2 PIPELINE
-- ============================================================


-- ============================================================
-- STEP 1: SUSPEND TASKS
-- ============================================================

ALTER TASK APBB_BANK.GOLD.TSK_CBS SUSPEND;

ALTER TASK APBB_BANK.GOLD.TSK_CBS_SILVER SUSPEND;

ALTER TASK APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2 SUSPEND;


-- ============================================================
-- STEP 2: ADD STREAM METADATA COLUMNS
-- These are normal application-defined target columns.
-- ============================================================

ALTER TABLE APBB_BANK.GOLD.DIM_CUSTOMER_SCD2
ADD COLUMN IF NOT EXISTS STREAM_ACTION VARCHAR(10);

ALTER TABLE APBB_BANK.GOLD.DIM_CUSTOMER_SCD2
ADD COLUMN IF NOT EXISTS STREAM_ISUPDATE BOOLEAN;

ALTER TABLE APBB_BANK.GOLD.DIM_CUSTOMER_SCD2
ADD COLUMN IF NOT EXISTS STREAM_ROW_ID VARCHAR(64);


-- ============================================================
-- STEP 3: CREATE CUSTOMER STREAM
-- ============================================================

CREATE STREAM IF NOT EXISTS
    APBB_BANK.GOLD.STM_CBS_CUSTOMER_SCD2

ON TABLE APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL

SHOW_INITIAL_ROWS = TRUE;


-- ============================================================
-- STEP 4: CREATE SCD TYPE 2 TASK
-- ============================================================

CREATE OR REPLACE TASK
    APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2

WAREHOUSE = COMPUTE_WH

AFTER APBB_BANK.GOLD.TSK_CBS_SILVER

WHEN SYSTEM$STREAM_HAS_DATA(
    'APBB_BANK.GOLD.STM_CBS_CUSTOMER_SCD2'
)

AS

BEGIN

    -- --------------------------------------------------------
    -- 4.1: CREATE TEMPORARY SOURCE TABLE
    -- --------------------------------------------------------

    CREATE OR REPLACE TEMP TABLE TMP_CUSTOMER_SCD2_CHANGES AS

    SELECT
        CUSTOMER_ID,
        CUSTOMER_NAME,
        CUSTOMER_GENDER,
        CUSTOMER_DOB,
        CUSTOMER_PAN_MASKED,
        CUSTOMER_OCCUPATION,
        CUSTOMER_ANNUAL_INCOME,
        CUSTOMER_SEGMENT,
        CUSTOMER_RISK_RATING,
        CUSTOMER_KYC_STATUS,
        CUSTOMER_MOBILE,
        CUSTOMER_EMAIL,
        CUSTOMER_ADDRESS_LINE1,
        CUSTOMER_CITY,
        CUSTOMER_STATE,
        CUSTOMER_POSTAL_CODE,
        CUSTOMER_SINCE,

        TRANSACTION_ID,
        TRANSACTION_TS AS EFFECTIVE_FROM,

        MD5(TO_JSON(ARRAY_CONSTRUCT(
            CUSTOMER_NAME,
            CUSTOMER_GENDER,
            CUSTOMER_DOB,
            CUSTOMER_PAN_MASKED,
            CUSTOMER_OCCUPATION,
            CUSTOMER_ANNUAL_INCOME,
            CUSTOMER_SEGMENT,
            CUSTOMER_RISK_RATING,
            CUSTOMER_KYC_STATUS,
            CUSTOMER_MOBILE,
            CUSTOMER_EMAIL,
            CUSTOMER_ADDRESS_LINE1,
            CUSTOMER_CITY,
            CUSTOMER_STATE,
            CUSTOMER_POSTAL_CODE,
            CUSTOMER_SINCE
        ))) AS ATTR_HASH,

        'INSERT'::VARCHAR(10) AS STREAM_ACTION,
        FALSE::BOOLEAN AS STREAM_ISUPDATE,
        NULL::VARCHAR(64) AS STREAM_ROW_ID,

        SYS_BATCH_ID,
        SYS_SOURCE_SYSTEM,
        SYS_INGESTED_AT

    FROM APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL

    WHERE 1 = 0;


    -- --------------------------------------------------------
    -- 4.2: SNAPSHOT EXISTING ACTIVE CUSTOMERS
    -- --------------------------------------------------------

    CREATE OR REPLACE TEMP TABLE TMP_CUSTOMER_SCD2_CURRENT AS

    SELECT
        CUSTOMER_ID,
        ATTR_HASH

    FROM APBB_BANK.GOLD.DIM_CUSTOMER_SCD2

    WHERE IS_ACTIVE = TRUE;


    -- --------------------------------------------------------
    -- 4.3: START TRANSACTION
    -- Read stream data inside the transaction.
    -- --------------------------------------------------------

    BEGIN TRANSACTION;


    INSERT INTO TMP_CUSTOMER_SCD2_CHANGES (
        CUSTOMER_ID,
        CUSTOMER_NAME,
        CUSTOMER_GENDER,
        CUSTOMER_DOB,
        CUSTOMER_PAN_MASKED,
        CUSTOMER_OCCUPATION,
        CUSTOMER_ANNUAL_INCOME,
        CUSTOMER_SEGMENT,
        CUSTOMER_RISK_RATING,
        CUSTOMER_KYC_STATUS,
        CUSTOMER_MOBILE,
        CUSTOMER_EMAIL,
        CUSTOMER_ADDRESS_LINE1,
        CUSTOMER_CITY,
        CUSTOMER_STATE,
        CUSTOMER_POSTAL_CODE,
        CUSTOMER_SINCE,
        TRANSACTION_ID,
        EFFECTIVE_FROM,
        ATTR_HASH,
        STREAM_ACTION,
        STREAM_ISUPDATE,
        STREAM_ROW_ID,
        SYS_BATCH_ID,
        SYS_SOURCE_SYSTEM,
        SYS_INGESTED_AT
    )

    SELECT
        CUSTOMER_ID,
        CUSTOMER_NAME,
        CUSTOMER_GENDER,
        CUSTOMER_DOB,
        CUSTOMER_PAN_MASKED,
        CUSTOMER_OCCUPATION,
        CUSTOMER_ANNUAL_INCOME,
        CUSTOMER_SEGMENT,
        CUSTOMER_RISK_RATING,
        CUSTOMER_KYC_STATUS,
        CUSTOMER_MOBILE,
        CUSTOMER_EMAIL,
        CUSTOMER_ADDRESS_LINE1,
        CUSTOMER_CITY,
        CUSTOMER_STATE,
        CUSTOMER_POSTAL_CODE,
        CUSTOMER_SINCE,

        TRANSACTION_ID,
        TRANSACTION_TS,

        MD5(TO_JSON(ARRAY_CONSTRUCT(
            CUSTOMER_NAME,
            CUSTOMER_GENDER,
            CUSTOMER_DOB,
            CUSTOMER_PAN_MASKED,
            CUSTOMER_OCCUPATION,
            CUSTOMER_ANNUAL_INCOME,
            CUSTOMER_SEGMENT,
            CUSTOMER_RISK_RATING,
            CUSTOMER_KYC_STATUS,
            CUSTOMER_MOBILE,
            CUSTOMER_EMAIL,
            CUSTOMER_ADDRESS_LINE1,
            CUSTOMER_CITY,
            CUSTOMER_STATE,
            CUSTOMER_POSTAL_CODE,
            CUSTOMER_SINCE
        ))),

        METADATA$ACTION AS STREAM_ACTION,
        METADATA$ISUPDATE AS STREAM_ISUPDATE,
        METADATA$ROW_ID::VARCHAR(64) AS STREAM_ROW_ID,

        SYS_BATCH_ID,
        SYS_SOURCE_SYSTEM,
        SYS_INGESTED_AT

    FROM APBB_BANK.GOLD.STM_CBS_CUSTOMER_SCD2

    WHERE METADATA$ACTION = 'INSERT'
      AND CUSTOMER_ID IS NOT NULL
      AND TRANSACTION_TS IS NOT NULL;


    -- --------------------------------------------------------
    -- 4.4: CLOSE EXISTING ACTIVE CUSTOMER RECORDS
    -- --------------------------------------------------------

    UPDATE APBB_BANK.GOLD.DIM_CUSTOMER_SCD2 T

    SET
        T.VALID_TO = S.FIRST_EFFECTIVE_FROM,
        T.IS_ACTIVE = FALSE,
        T.SYS_UPDATED_AT =
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ(3)

    FROM (

        WITH SOURCE_WITH_PREVIOUS AS (

            SELECT
                S.*,

                LAG(S.ATTR_HASH) OVER (
                    PARTITION BY S.CUSTOMER_ID
                    ORDER BY
                        S.EFFECTIVE_FROM,
                        S.SYS_INGESTED_AT,
                        S.TRANSACTION_ID,
                        S.STREAM_ROW_ID
                ) AS PREVIOUS_BATCH_HASH

            FROM TMP_CUSTOMER_SCD2_CHANGES S
        )

        SELECT
            S.CUSTOMER_ID,
            MIN(S.EFFECTIVE_FROM) AS FIRST_EFFECTIVE_FROM

        FROM SOURCE_WITH_PREVIOUS S

        LEFT JOIN TMP_CUSTOMER_SCD2_CURRENT C
            ON S.CUSTOMER_ID = C.CUSTOMER_ID

        WHERE S.ATTR_HASH IS DISTINCT FROM
            COALESCE(
                S.PREVIOUS_BATCH_HASH,
                C.ATTR_HASH
            )

        GROUP BY S.CUSTOMER_ID

    ) S

    WHERE T.CUSTOMER_ID = S.CUSTOMER_ID
      AND T.IS_ACTIVE = TRUE;


    -- --------------------------------------------------------
    -- 4.5: INSERT ALL CHANGED CUSTOMER VERSIONS
    -- --------------------------------------------------------

    INSERT INTO APBB_BANK.GOLD.DIM_CUSTOMER_SCD2 (

        CUSTOMER_SK,
        CUSTOMER_ID,
        CUSTOMER_NAME,
        CUSTOMER_GENDER,
        CUSTOMER_DOB,
        CUSTOMER_PAN_MASKED,
        CUSTOMER_OCCUPATION,
        CUSTOMER_ANNUAL_INCOME,
        CUSTOMER_SEGMENT,
        CUSTOMER_RISK_RATING,
        CUSTOMER_KYC_STATUS,
        CUSTOMER_MOBILE,
        CUSTOMER_EMAIL,
        CUSTOMER_ADDRESS_LINE1,
        CUSTOMER_CITY,
        CUSTOMER_STATE,
        CUSTOMER_POSTAL_CODE,
        CUSTOMER_SINCE,

        ATTR_HASH,
        VALID_FROM,
        VALID_TO,
        IS_ACTIVE,

        STREAM_ACTION,
        STREAM_ISUPDATE,
        STREAM_ROW_ID,

        SYS_BATCH_ID,
        SYS_SOURCE_SYSTEM,
        SYS_INGESTED_AT,
        SYS_UPDATED_AT
    )

    WITH SOURCE_WITH_PREVIOUS AS (

        SELECT
            S.*,

            LAG(S.ATTR_HASH) OVER (
                PARTITION BY S.CUSTOMER_ID
                ORDER BY
                    S.EFFECTIVE_FROM,
                    S.SYS_INGESTED_AT,
                    S.TRANSACTION_ID,
                    S.STREAM_ROW_ID
            ) AS PREVIOUS_BATCH_HASH

        FROM TMP_CUSTOMER_SCD2_CHANGES S
    ),

    CHANGED_CUSTOMER AS (

        SELECT
            S.*

        FROM SOURCE_WITH_PREVIOUS S

        LEFT JOIN TMP_CUSTOMER_SCD2_CURRENT C
            ON S.CUSTOMER_ID = C.CUSTOMER_ID

        WHERE S.ATTR_HASH IS DISTINCT FROM
            COALESCE(
                S.PREVIOUS_BATCH_HASH,
                C.ATTR_HASH
            )
    ),

    CUSTOMER_TIMELINE AS (

        SELECT
            *,

            LEAD(EFFECTIVE_FROM) OVER (
                PARTITION BY CUSTOMER_ID
                ORDER BY
                    EFFECTIVE_FROM,
                    SYS_INGESTED_AT,
                    TRANSACTION_ID,
                    STREAM_ROW_ID
            ) AS NEXT_EFFECTIVE_FROM

        FROM CHANGED_CUSTOMER
    )

    SELECT

        SHA2(
            CONCAT_WS(
                '|',
                CUSTOMER_ID,
                ATTR_HASH,
                TO_VARCHAR(EFFECTIVE_FROM),
                TRANSACTION_ID,
                STREAM_ROW_ID
            ),
            256
        ) AS CUSTOMER_SK,

        CUSTOMER_ID,
        CUSTOMER_NAME,
        CUSTOMER_GENDER,
        CUSTOMER_DOB,
        CUSTOMER_PAN_MASKED,
        CUSTOMER_OCCUPATION,
        CUSTOMER_ANNUAL_INCOME,
        CUSTOMER_SEGMENT,
        CUSTOMER_RISK_RATING,
        CUSTOMER_KYC_STATUS,
        CUSTOMER_MOBILE,
        CUSTOMER_EMAIL,
        CUSTOMER_ADDRESS_LINE1,
        CUSTOMER_CITY,
        CUSTOMER_STATE,
        CUSTOMER_POSTAL_CODE,
        CUSTOMER_SINCE,

        ATTR_HASH,

        EFFECTIVE_FROM AS VALID_FROM,

        COALESCE(
            NEXT_EFFECTIVE_FROM,
            '9999-12-31 23:59:59.999'::TIMESTAMP_NTZ(3)
        ) AS VALID_TO,

        IFF(
            NEXT_EFFECTIVE_FROM IS NULL,
            TRUE,
            FALSE
        ) AS IS_ACTIVE,

        STREAM_ACTION,
        STREAM_ISUPDATE,
        STREAM_ROW_ID,

        SYS_BATCH_ID,
        SYS_SOURCE_SYSTEM,
        SYS_INGESTED_AT,

        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ(3)

    FROM CUSTOMER_TIMELINE;


    -- --------------------------------------------------------
    -- 4.6: COMMIT TRANSACTION
    -- --------------------------------------------------------

    COMMIT;

END;


-- ============================================================
-- STEP 5: RESUME TASKS
-- ============================================================

ALTER TASK APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2 RESUME;

ALTER TASK APBB_BANK.GOLD.TSK_CBS_SILVER RESUME;

ALTER TASK APBB_BANK.GOLD.TSK_CBS RESUME;


-- ============================================================
-- STEP 6: VERIFY SCD2 DATA
-- ============================================================

SELECT
    CUSTOMER_ID,
    CUSTOMER_NAME,
    CUSTOMER_CITY,
    CUSTOMER_SK,
    ATTR_HASH,
    VALID_FROM,
    VALID_TO,
    IS_ACTIVE,

    STREAM_ACTION,
    STREAM_ISUPDATE,
    STREAM_ROW_ID

FROM APBB_BANK.GOLD.DIM_CUSTOMER_SCD2

ORDER BY
    CUSTOMER_ID,
    VALID_FROM;


-- ============================================================
-- STEP 7: CHECK DUPLICATE ACTIVE CUSTOMERS
-- Expected result: ZERO ROWS
-- ============================================================

SELECT
    CUSTOMER_ID,
    COUNT(*) AS ACTIVE_COUNT

FROM APBB_BANK.GOLD.DIM_CUSTOMER_SCD2

WHERE IS_ACTIVE = TRUE

GROUP BY CUSTOMER_ID

HAVING COUNT(*) > 1;


-- ============================================================
-- STEP 8: CHECK TOTAL RECORDS
-- ============================================================

SELECT
    COUNT(*) AS TOTAL_RECORDS,

    COUNT(DISTINCT CUSTOMER_ID) AS TOTAL_CUSTOMERS,

    COUNT_IF(IS_ACTIVE = TRUE) AS ACTIVE_RECORDS,

    COUNT_IF(IS_ACTIVE = FALSE) AS HISTORICAL_RECORDS

FROM APBB_BANK.GOLD.DIM_CUSTOMER_SCD2;


-- ============================================================
-- STEP 9: VERIFY STREAM METADATA
-- ============================================================

SELECT
    STREAM_ACTION,
    STREAM_ISUPDATE,
    COUNT(*) AS TOTAL_RECORDS

FROM APBB_BANK.GOLD.DIM_CUSTOMER_SCD2

GROUP BY
    STREAM_ACTION,
    STREAM_ISUPDATE;


-- ============================================================
-- STEP 10: CHECK TASK EXECUTION HISTORY
-- ============================================================

SELECT
    NAME,
    STATE,
    SCHEDULED_TIME,
    QUERY_START_TIME,
    COMPLETED_TIME,
    ERROR_CODE,
    ERROR_MESSAGE

FROM TABLE(
    APBB_BANK.INFORMATION_SCHEMA.TASK_HISTORY(
        TASK_NAME => 'TSK_DIM_CUSTOMER_SCD2',
        RESULT_LIMIT => 20
    )
)

ORDER BY SCHEDULED_TIME DESC;


-- ============================================================
-- STEP 11: CHECK CUSTOMER STREAM
-- ============================================================

SELECT
    SYSTEM$STREAM_HAS_DATA(
        'APBB_BANK.GOLD.STM_CBS_CUSTOMER_SCD2'
    ) AS STREAM_HAS_DATA;