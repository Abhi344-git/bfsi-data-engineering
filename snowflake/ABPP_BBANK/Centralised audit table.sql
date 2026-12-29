-- ============================================================
-- STEP 1: CREATE CENTRALIZED AUDIT SCHEMA
-- Purpose: Store monitoring information for all source systems.
-- ============================================================

CREATE SCHEMA IF NOT EXISTS APBB_BANK.AUDIT;


-- ============================================================
-- STEP 2: CREATE CENTRALIZED AUDIT MASTER TABLE
-- Purpose: Store one record for every pipeline execution.
-- Supports: ATM, CBS, LOAN, NPCI and future DBT pipelines.
-- ============================================================

CREATE OR REPLACE TABLE APBB_BANK.AUDIT.ETL_AUDIT_MASTER
(
    AUDIT_ID          VARCHAR DEFAULT UUID_STRING(),
    RUN_ID            VARCHAR,

    SOURCE_SYSTEM     VARCHAR,
    PIPELINE_NAME     VARCHAR,

    SOURCE_TABLE      VARCHAR,
    TARGET_TABLE      VARCHAR,

    START_TIME        TIMESTAMP_NTZ,
    END_TIME          TIMESTAMP_NTZ,

    SOURCE_COUNT      NUMBER(38,0) DEFAULT 0,
    INSERT_COUNT      NUMBER(38,0) DEFAULT 0,
    UPDATE_COUNT      NUMBER(38,0) DEFAULT 0,
    ERROR_COUNT       NUMBER(38,0) DEFAULT 0,

    STATUS            VARCHAR,
    ERROR_MESSAGE     VARCHAR,

    CREATED_AT        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    UPDATED_AT        TIMESTAMP_NTZ
);


-- ============================================================
-- STEP 3: VERIFY AUDIT MASTER TABLE
-- Purpose: Check that the table has been created correctly.
-- ============================================================

DESC TABLE APBB_BANK.AUDIT.ETL_AUDIT_MASTER;


-- ============================================================
-- STEP 4: CHECK PIPELINE MONITORING RECORDS
-- Purpose: View execution status and record counts.
-- ============================================================

SELECT
    AUDIT_ID,
    RUN_ID,
    SOURCE_SYSTEM,
    PIPELINE_NAME,
    SOURCE_TABLE,
    TARGET_TABLE,
    START_TIME,
    END_TIME,
    SOURCE_COUNT,
    INSERT_COUNT,
    UPDATE_COUNT,
    ERROR_COUNT,
    STATUS,
    ERROR_MESSAGE,
    CREATED_AT,
    UPDATED_AT
FROM APBB_BANK.AUDIT.ETL_AUDIT_MASTER
ORDER BY START_TIME DESC;


-- ============================================================
-- STEP 5: CHECK PIPELINE EXECUTION SUMMARY
-- Purpose: Get system-wise pipeline execution statistics.
-- ============================================================

SELECT
    SOURCE_SYSTEM,
    STATUS,
    COUNT(*) AS TOTAL_PIPELINE_RUNS,
    SUM(SOURCE_COUNT) AS TOTAL_SOURCE_RECORDS,
    SUM(INSERT_COUNT) AS TOTAL_INSERTED_RECORDS,
    SUM(UPDATE_COUNT) AS TOTAL_UPDATED_RECORDS,
    SUM(ERROR_COUNT) AS TOTAL_ERRORS
FROM APBB_BANK.AUDIT.ETL_AUDIT_MASTER
GROUP BY
    SOURCE_SYSTEM,
    STATUS
ORDER BY
    SOURCE_SYSTEM,
    STATUS;


-- ============================================================
-- STEP 6: CHECK PIPELINE EXECUTION DURATION
-- Purpose: Calculate how long each pipeline took to execute.
-- ============================================================

SELECT
    RUN_ID,
    SOURCE_SYSTEM,
    PIPELINE_NAME,
    START_TIME,
    END_TIME,
    DATEDIFF(SECOND, START_TIME, END_TIME)
        AS PIPELINE_DURATION_SECONDS,
    STATUS
FROM APBB_BANK.AUDIT.ETL_AUDIT_MASTER
WHERE END_TIME IS NOT NULL
ORDER BY START_TIME DESC;-- ============================================================
-- CENTRALIZED ETL AUDIT MASTER TABLE
-- Monitors:
-- 1. LANDING TO BRONZE
-- 2. BRONZE TO SILVER
-- ============================================================

CREATE TABLE IF NOT EXISTS APBB_BANK.AUDIT.ETL_AUDIT_MASTER
(
    AUDIT_ID              VARCHAR DEFAULT UUID_STRING(),
    RUN_ID                VARCHAR,

    SOURCE_SYSTEM         VARCHAR,
    PIPELINE_NAME         VARCHAR,

    SOURCE_LAYER          VARCHAR,
    TARGET_LAYER          VARCHAR,

    SOURCE_TABLE          VARCHAR,
    TARGET_TABLE          VARCHAR,

    START_TIME            TIMESTAMP_NTZ,
    END_TIME              TIMESTAMP_NTZ,

    SOURCE_COUNT          NUMBER(38,0) DEFAULT 0,
    INSERT_COUNT          NUMBER(38,0) DEFAULT 0,
    UPDATE_COUNT          NUMBER(38,0) DEFAULT 0,

    PENDING_FILE_COUNT    NUMBER(38,0) DEFAULT 0,

    CONSUMED_COUNT        NUMBER(38,0) DEFAULT 0,
    QUARANTINE_COUNT      NUMBER(38,0) DEFAULT 0,

    ERROR_COUNT           NUMBER(38,0) DEFAULT 0,

    STATUS                VARCHAR,
    ERROR_MESSAGE         VARCHAR,

    CREATED_AT            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    UPDATED_AT            TIMESTAMP_NTZ
);


-- ============================================================
-- ADD NEW COLUMNS TO AN EXISTING AUDIT TABLE
-- Existing audit records will not be deleted.
-- ============================================================

ALTER TABLE APBB_BANK.AUDIT.ETL_AUDIT_MASTER
ADD COLUMN IF NOT EXISTS SOURCE_LAYER VARCHAR;

ALTER TABLE APBB_BANK.AUDIT.ETL_AUDIT_MASTER
ADD COLUMN IF NOT EXISTS TARGET_LAYER VARCHAR;

ALTER TABLE APBB_BANK.AUDIT.ETL_AUDIT_MASTER
ADD COLUMN IF NOT EXISTS PENDING_FILE_COUNT NUMBER(38,0) DEFAULT 0;

ALTER TABLE APBB_BANK.AUDIT.ETL_AUDIT_MASTER
ADD COLUMN IF NOT EXISTS CONSUMED_COUNT NUMBER(38,0) DEFAULT 0;

ALTER TABLE APBB_BANK.AUDIT.ETL_AUDIT_MASTER
ADD COLUMN IF NOT EXISTS QUARANTINE_COUNT NUMBER(38,0) DEFAULT 0;


-- ============================================================
-- VERIFY AUDIT MASTER TABLE
-- ============================================================

DESC TABLE APBB_BANK.AUDIT.ETL_AUDIT_MASTER;


-- ============================================================
-- VIEW AUDIT MASTER RECORDS
-- ============================================================

SELECT *
FROM APBB_BANK.AUDIT.ETL_AUDIT_MASTER
ORDER BY CREATED_AT DESC;