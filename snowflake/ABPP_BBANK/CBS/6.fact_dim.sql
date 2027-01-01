
-- ============================================================
-- FILE: 6.fact_dim.sql
-- GOLD PHYSICAL FACT TABLE
-- INCREMENTAL PIPELINE: STREAM + TASK + MERGE
-- ============================================================


-- ============================================================
-- STEP 1: CREATE FACT STREAM
-- ============================================================

CREATE STREAM IF NOT EXISTS
    APBB_BANK.GOLD.STM_CBS_FACT

ON TABLE APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL

SHOW_INITIAL_ROWS = TRUE;


-- ============================================================
-- STEP 2: CREATE FACT TASK
-- Wait for Customer and Branch Dimension tasks.
-- ============================================================

CREATE OR REPLACE TASK
    APBB_BANK.GOLD.TSK_FACT_CBS_TRANSACTION

WAREHOUSE = COMPUTE_WH

AFTER APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2

WHEN SYSTEM$STREAM_HAS_DATA(
    'APBB_BANK.GOLD.STM_CBS_FACT'
)

AS

MERGE INTO APBB_BANK.GOLD.FACT_CBS_TRANSACTION T

USING (

    -- ========================================================
    -- STEP 2.1: READ INCREMENTAL STREAM DATA
    -- ========================================================

    WITH STREAM_CHANGES AS (

        SELECT
            TRANSACTION_ID,
            TRANSACTION_TS,
            VALUE_DATE,
            TXN_TYPE,
            DEBIT_CREDIT,
            CURRENCY_CODE,
            CHANNEL_CODE,
            COUNTERPARTY,
            DESCRIPTION,
            REFERENCE_NO,
            STATUS,
            SOURCE_SEQUENCE,
            AMOUNT,
            BALANCE_AFTER,
            FEE_AMOUNT,
            TAX_AMOUNT,

            CUSTOMER_ID,

            ACCOUNT_ID,
            ACCOUNT_NUMBER_MASKED,
            ACCOUNT_TYPE,
            ACCOUNT_STATUS,
            ACCOUNT_OPEN_DATE,

            PRODUCT_CODE,
            PRODUCT_NAME,
            PRODUCT_CATEGORY,
            PRODUCT_TYPE,

            BRANCH_CODE,
            BRANCH_NAME,
            BRANCH_IFSC,
            BRANCH_CITY,
            BRANCH_STATE,
            BRANCH_REGION,

            MERCHANT_ID,
            MERCHANT_NAME,
            MERCHANT_MCC,
            MERCHANT_CATEGORY,
            MERCHANT_CITY,

            SYS_BATCH_ID,
            SYS_SOURCE_SYSTEM,
            SYS_INGESTED_AT

        FROM APBB_BANK.GOLD.STM_CBS_FACT

        WHERE METADATA$ACTION = 'INSERT'
          AND TRANSACTION_ID IS NOT NULL

        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY TRANSACTION_ID
            ORDER BY
                SYS_INGESTED_AT DESC NULLS LAST,
                TRANSACTION_TS DESC NULLS LAST
        ) = 1

    )

    -- ========================================================
    -- STEP 2.2: JOIN CUSTOMER AND BRANCH DIMENSIONS
    -- ========================================================

    SELECT

        -- TRANSACTION DETAILS

        S.TRANSACTION_ID,
        S.TRANSACTION_TS,
        S.VALUE_DATE,
        S.TXN_TYPE,
        S.DEBIT_CREDIT,
        S.CURRENCY_CODE,
        S.CHANNEL_CODE,
        S.COUNTERPARTY,
        S.DESCRIPTION,
        S.REFERENCE_NO,
        S.STATUS,
        S.SOURCE_SEQUENCE,
        S.AMOUNT,
        S.BALANCE_AFTER,
        S.FEE_AMOUNT,
        S.TAX_AMOUNT,

        -- CUSTOMER DIMENSION

        C.CUSTOMER_SK,
        S.CUSTOMER_ID,

        -- ACCOUNT DETAILS

        S.ACCOUNT_ID,
        S.ACCOUNT_NUMBER_MASKED,
        S.ACCOUNT_TYPE,
        S.ACCOUNT_STATUS,
        S.ACCOUNT_OPEN_DATE,

        -- PRODUCT DETAILS

        S.PRODUCT_CODE,
        S.PRODUCT_NAME,
        S.PRODUCT_CATEGORY,
        S.PRODUCT_TYPE,

        -- BRANCH DIMENSION

        B.BRANCH_SK,
        S.BRANCH_CODE,
        S.BRANCH_NAME,
        S.BRANCH_IFSC,
        S.BRANCH_CITY,
        S.BRANCH_STATE,
        S.BRANCH_REGION,

        -- MERCHANT DETAILS

        S.MERCHANT_ID,
        S.MERCHANT_NAME,
        S.MERCHANT_MCC,
        S.MERCHANT_CATEGORY,
        S.MERCHANT_CITY,

        -- AUDIT METADATA

        S.SYS_BATCH_ID,
        S.SYS_SOURCE_SYSTEM,
        S.SYS_INGESTED_AT

    FROM STREAM_CHANGES S

    -- CUSTOMER SCD TYPE 2 JOIN

    LEFT JOIN APBB_BANK.GOLD.DIM_CUSTOMER_SCD2 C

        ON S.CUSTOMER_ID = C.CUSTOMER_ID

       AND S.TRANSACTION_TS >= C.VALID_FROM

       AND S.TRANSACTION_TS < C.VALID_TO

    -- BRANCH DIMENSION JOIN

    LEFT JOIN APBB_BANK.GOLD.DIM_BRANCH B

        ON UPPER(TRIM(S.BRANCH_CODE)) = B.BRANCH_CODE

       AND UPPER(TRIM(S.BRANCH_IFSC)) = B.BRANCH_IFSC

    -- PREVENT MULTIPLE DIMENSION MATCHES

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY S.TRANSACTION_ID
        ORDER BY
            C.VALID_FROM DESC NULLS LAST,
            S.SYS_INGESTED_AT DESC NULLS LAST
    ) = 1

) S

-- ============================================================
-- STEP 3: MATCH EXISTING TRANSACTIONS
-- ============================================================

ON T.TRANSACTION_ID = S.TRANSACTION_ID


-- ============================================================
-- STEP 4: UPDATE EXISTING TRANSACTIONS
-- ============================================================

WHEN MATCHED THEN UPDATE SET

    T.TRANSACTION_TS = S.TRANSACTION_TS,
    T.VALUE_DATE = S.VALUE_DATE,
    T.TXN_TYPE = S.TXN_TYPE,
    T.DEBIT_CREDIT = S.DEBIT_CREDIT,
    T.CURRENCY_CODE = S.CURRENCY_CODE,
    T.CHANNEL_CODE = S.CHANNEL_CODE,
    T.COUNTERPARTY = S.COUNTERPARTY,
    T.DESCRIPTION = S.DESCRIPTION,
    T.REFERENCE_NO = S.REFERENCE_NO,
    T.STATUS = S.STATUS,
    T.SOURCE_SEQUENCE = S.SOURCE_SEQUENCE,
    T.AMOUNT = S.AMOUNT,
    T.BALANCE_AFTER = S.BALANCE_AFTER,
    T.FEE_AMOUNT = S.FEE_AMOUNT,
    T.TAX_AMOUNT = S.TAX_AMOUNT,

    T.CUSTOMER_SK = S.CUSTOMER_SK,
    T.CUSTOMER_ID = S.CUSTOMER_ID,

    T.ACCOUNT_ID = S.ACCOUNT_ID,
    T.ACCOUNT_NUMBER_MASKED = S.ACCOUNT_NUMBER_MASKED,
    T.ACCOUNT_TYPE = S.ACCOUNT_TYPE,
    T.ACCOUNT_STATUS = S.ACCOUNT_STATUS,
    T.ACCOUNT_OPEN_DATE = S.ACCOUNT_OPEN_DATE,

    T.PRODUCT_CODE = S.PRODUCT_CODE,
    T.PRODUCT_NAME = S.PRODUCT_NAME,
    T.PRODUCT_CATEGORY = S.PRODUCT_CATEGORY,
    T.PRODUCT_TYPE = S.PRODUCT_TYPE,

    T.BRANCH_SK = S.BRANCH_SK,
    T.BRANCH_CODE = S.BRANCH_CODE,
    T.BRANCH_NAME = S.BRANCH_NAME,
    T.BRANCH_IFSC = S.BRANCH_IFSC,
    T.BRANCH_CITY = S.BRANCH_CITY,
    T.BRANCH_STATE = S.BRANCH_STATE,
    T.BRANCH_REGION = S.BRANCH_REGION,

    T.MERCHANT_ID = S.MERCHANT_ID,
    T.MERCHANT_NAME = S.MERCHANT_NAME,
    T.MERCHANT_MCC = S.MERCHANT_MCC,
    T.MERCHANT_CATEGORY = S.MERCHANT_CATEGORY,
    T.MERCHANT_CITY = S.MERCHANT_CITY,

    T.SYS_BATCH_ID = S.SYS_BATCH_ID,
    T.SYS_SOURCE_SYSTEM = S.SYS_SOURCE_SYSTEM,
    T.SYS_INGESTED_AT = S.SYS_INGESTED_AT


-- ============================================================
-- STEP 5: INSERT NEW TRANSACTIONS
-- ============================================================

WHEN NOT MATCHED THEN INSERT (

    TRANSACTION_ID,
    TRANSACTION_TS,
    VALUE_DATE,
    TXN_TYPE,
    DEBIT_CREDIT,
    CURRENCY_CODE,
    CHANNEL_CODE,
    COUNTERPARTY,
    DESCRIPTION,
    REFERENCE_NO,
    STATUS,
    SOURCE_SEQUENCE,
    AMOUNT,
    BALANCE_AFTER,
    FEE_AMOUNT,
    TAX_AMOUNT,

    CUSTOMER_SK,
    CUSTOMER_ID,

    ACCOUNT_ID,
    ACCOUNT_NUMBER_MASKED,
    ACCOUNT_TYPE,
    ACCOUNT_STATUS,
    ACCOUNT_OPEN_DATE,

    PRODUCT_CODE,
    PRODUCT_NAME,
    PRODUCT_CATEGORY,
    PRODUCT_TYPE,

    BRANCH_SK,
    BRANCH_CODE,
    BRANCH_NAME,
    BRANCH_IFSC,
    BRANCH_CITY,
    BRANCH_STATE,
    BRANCH_REGION,

    MERCHANT_ID,
    MERCHANT_NAME,
    MERCHANT_MCC,
    MERCHANT_CATEGORY,
    MERCHANT_CITY,

    SYS_BATCH_ID,
    SYS_SOURCE_SYSTEM,
    SYS_INGESTED_AT

)

VALUES (

    S.TRANSACTION_ID,
    S.TRANSACTION_TS,
    S.VALUE_DATE,
    S.TXN_TYPE,
    S.DEBIT_CREDIT,
    S.CURRENCY_CODE,
    S.CHANNEL_CODE,
    S.COUNTERPARTY,
    S.DESCRIPTION,
    S.REFERENCE_NO,
    S.STATUS,
    S.SOURCE_SEQUENCE,
    S.AMOUNT,
    S.BALANCE_AFTER,
    S.FEE_AMOUNT,
    S.TAX_AMOUNT,

    S.CUSTOMER_SK,
    S.CUSTOMER_ID,

    S.ACCOUNT_ID,
    S.ACCOUNT_NUMBER_MASKED,
    S.ACCOUNT_TYPE,
    S.ACCOUNT_STATUS,
    S.ACCOUNT_OPEN_DATE,

    S.PRODUCT_CODE,
    S.PRODUCT_NAME,
    S.PRODUCT_CATEGORY,
    S.PRODUCT_TYPE,

    S.BRANCH_SK,
    S.BRANCH_CODE,
    S.BRANCH_NAME,
    S.BRANCH_IFSC,
    S.BRANCH_CITY,
    S.BRANCH_STATE,
    S.BRANCH_REGION,

    S.MERCHANT_ID,
    S.MERCHANT_NAME,
    S.MERCHANT_MCC,
    S.MERCHANT_CATEGORY,
    S.MERCHANT_CITY,

    S.SYS_BATCH_ID,
    S.SYS_SOURCE_SYSTEM,
    S.SYS_INGESTED_AT

);


-- ============================================================
-- STEP 6: RESUME FACT TASK
-- ============================================================

ALTER TASK
    APBB_BANK.GOLD.TSK_FACT_CBS_TRANSACTION
RESUME;


-- ============================================================
-- STEP 7: VERIFY FACT DATA
-- ============================================================

SELECT
    TRANSACTION_ID,
    TRANSACTION_TS,
    CUSTOMER_SK,
    CUSTOMER_ID,
    BRANCH_SK,
    BRANCH_CODE,
    BRANCH_IFSC,
    AMOUNT,
    DEBIT_CREDIT

FROM APBB_BANK.GOLD.FACT_CBS_TRANSACTION

ORDER BY TRANSACTION_TS DESC;


-- ============================================================
-- STEP 8: CHECK DUPLICATE TRANSACTIONS
-- EXPECTED RESULT: ZERO ROWS
-- ============================================================

SELECT
    TRANSACTION_ID,
    COUNT(*) AS TOTAL_COUNT

FROM APBB_BANK.GOLD.FACT_CBS_TRANSACTION

GROUP BY TRANSACTION_ID

HAVING COUNT(*) > 1;


-- ============================================================
-- STEP 9: CHECK MISSING CUSTOMER SK
-- ============================================================

SELECT
    TRANSACTION_ID,
    CUSTOMER_ID,
    CUSTOMER_SK

FROM APBB_BANK.GOLD.FACT_CBS_TRANSACTION

WHERE CUSTOMER_ID IS NOT NULL
  AND CUSTOMER_SK IS NULL;


-- ============================================================
-- STEP 10: CHECK MISSING BRANCH SK
-- ============================================================

SELECT
    TRANSACTION_ID,
    BRANCH_CODE,
    BRANCH_IFSC,
    BRANCH_SK

FROM APBB_BANK.GOLD.FACT_CBS_TRANSACTION

WHERE BRANCH_CODE IS NOT NULL
  AND BRANCH_IFSC IS NOT NULL
  AND BRANCH_SK IS NULL;


-- ============================================================
-- STEP 11: CHECK STREAM STATUS
-- ============================================================

SELECT
    SYSTEM$STREAM_HAS_DATA(
        'APBB_BANK.GOLD.STM_CBS_FACT'
    ) AS STREAM_HAS_DATA;


-- ============================================================
-- STEP 12: CHECK TASK HISTORY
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
        TASK_NAME => 'TSK_FACT_CBS_TRANSACTION',
        RESULT_LIMIT => 20
    )
)

ORDER BY SCHEDULED_TIME DESC;


-- ============================================================
-- STEP 13: CHECK FACT TABLE STRUCTURE
-- ============================================================

SELECT
    COLUMN_NAME,
    DATA_TYPE,
    ORDINAL_POSITION

FROM APBB_BANK.INFORMATION_SCHEMA.COLUMNS

WHERE TABLE_SCHEMA = 'GOLD'
  AND TABLE_NAME = 'FACT_CBS_TRANSACTION'

ORDER BY ORDINAL_POSITION;


-- ============================================================
-- END OF 6.fact_dim.sql
-- ============================================================
