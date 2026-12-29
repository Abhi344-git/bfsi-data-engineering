-- ============================================================
-- CENTRALIZED ETL AUDIT ERROR TABLE
-- Stores detailed error information for failed or rejected records.
-- ============================================================

CREATE TABLE IF NOT EXISTS APBB_BANK.AUDIT.ETL_AUDIT_ERROR
(
    ERROR_ID              VARCHAR DEFAULT UUID_STRING(),

    AUDIT_ID              VARCHAR,
    RUN_ID                VARCHAR,

    SOURCE_SYSTEM         VARCHAR,
    PIPELINE_NAME         VARCHAR,

    SOURCE_TABLE          VARCHAR,
    TARGET_TABLE          VARCHAR,

    RECORD_ID             VARCHAR,

    ERROR_TYPE            VARCHAR,
    ERROR_CODE            VARCHAR,
    ERROR_MESSAGE         VARCHAR,

    ERROR_TIMESTAMP       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),

    CREATED_AT            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);


-- ============================================================
-- VERIFY AUDIT ERROR TABLE
-- ============================================================

DESC TABLE APBB_BANK.AUDIT.ETL_AUDIT_ERROR;


-- ============================================================
-- VIEW AUDIT ERROR RECORDS
-- ============================================================

SELECT *
FROM APBB_BANK.AUDIT.ETL_AUDIT_ERROR
ORDER BY ERROR_TIMESTAMP DESC;

