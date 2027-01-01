
CREATE SCHEMA IF NOT EXISTS APBB_BANK.BRONZE;

CREATE OR REPLACE TABLE APBB_BANK.BRONZE.CBS_TRANSACTION_WIDE (
    transaction_id VARCHAR(32),
    transaction_ts TIMESTAMP_NTZ(3),
    value_date DATE,
    txn_type VARCHAR(100),
    debit_credit VARCHAR(32),
    amount VARCHAR(32),
    currency_code VARCHAR(32),
    channel_code VARCHAR(32),
    counterparty VARCHAR(256),
    description VARCHAR(1000),
    reference_no VARCHAR(128),
    status VARCHAR(32),
    balance_after NUMBER(19,6),
    source_sequence BIGINT,
    fee_amount NUMBER(19,6),
    tax_amount NUMBER(19,6),
    account_id VARCHAR(32),
    account_number_masked VARCHAR(32),
    account_type VARCHAR(32),
    account_status VARCHAR(32),
    account_open_date DATE,
    product_code VARCHAR(32),
    product_name VARCHAR(128),
    product_category VARCHAR(64),
    product_type VARCHAR(64),
    branch_code VARCHAR(32),
    branch_name VARCHAR(128),
    branch_ifsc VARCHAR(32),
    branch_city VARCHAR(64),
    branch_state VARCHAR(32),
    branch_region VARCHAR(32),
    customer_id VARCHAR(32),
    customer_name VARCHAR(128),
    customer_gender VARCHAR(16),
    customer_dob DATE,
    customer_pan_masked VARCHAR(32),
    customer_occupation VARCHAR(128),
    customer_annual_income NUMBER(19,6),
    customer_segment VARCHAR(32),
    customer_risk_rating VARCHAR(32),
    customer_kyc_status VARCHAR(32),
    customer_mobile VARCHAR(32),
    customer_email VARCHAR(256),
    customer_address_line1 VARCHAR(256),
    customer_city VARCHAR(64),
    customer_state VARCHAR(32),
    customer_postal_code VARCHAR(16),
    customer_since DATE,
    merchant_id VARCHAR(32),
    merchant_name VARCHAR(128),
    merchant_mcc VARCHAR(32),
    merchant_category VARCHAR(64),
    merchant_city VARCHAR(64),
    sys_batch_id VARCHAR(64),
    sys_source_system VARCHAR(128),
    sys_source_file_name VARCHAR(256),
    sys_record_hash VARCHAR(64),
    sys_ingested_at TIMESTAMP_NTZ(3),
    stream_action VARCHAR(10),
    stream_isupdate BOOLEAN,
    stream_row_id VARCHAR(64)
);
-- VERIFY TABLE
DESC TABLE APBB_BANK.BRONZE.CBS_TRANSACTION_WIDE;

SELECT COUNT(*) AS TOTAL_COLUMNS
FROM APBB_BANK.INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = 'BRONZE'
AND TABLE_NAME = 'CBS_TRANSACTION_WIDE';


-- STEP 3A: CREATE SILVER TABLE

CREATE SCHEMA IF NOT EXISTS APBB_BANK.SILVER;

CREATE OR REPLACE TABLE APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL (
    transaction_id VARCHAR(32),
    transaction_ts TIMESTAMP_NTZ(3),
    value_date DATE,
    txn_type VARCHAR(100),
    debit_credit VARCHAR(10),
    amount NUMBER(19,6),
    currency_code VARCHAR(10),
    channel_code VARCHAR(32),
    counterparty VARCHAR(256),
    description VARCHAR(1000),
    reference_no VARCHAR(128),
    status VARCHAR(32),
    balance_after NUMBER(19,6),
    source_sequence NUMBER(38,0),
    fee_amount NUMBER(19,6),
    tax_amount NUMBER(19,6),
    account_id VARCHAR(32),
    account_number_masked VARCHAR(32),
    account_type VARCHAR(32),
    account_status VARCHAR(32),
    account_open_date DATE,
    product_code VARCHAR(32),
    product_name VARCHAR(128),
    product_category VARCHAR(64),
    product_type VARCHAR(64),
    branch_code VARCHAR(32),
    branch_name VARCHAR(128),
    branch_ifsc VARCHAR(32),
    branch_city VARCHAR(64),
    branch_state VARCHAR(32),
    branch_region VARCHAR(32),
    customer_id VARCHAR(32),
    customer_name VARCHAR(128),
    customer_gender VARCHAR(16),
    customer_dob DATE,
    customer_pan_masked VARCHAR(32),
    customer_occupation VARCHAR(128),
    customer_annual_income NUMBER(19,6),
    customer_segment VARCHAR(32),
    customer_risk_rating VARCHAR(32),
    customer_kyc_status VARCHAR(32),
    customer_mobile VARCHAR(32),
    customer_email VARCHAR(256),
    customer_address_line1 VARCHAR(256),
    customer_city VARCHAR(64),
    customer_state VARCHAR(32),
    customer_postal_code VARCHAR(16),
    customer_since DATE,
    merchant_id VARCHAR(32),
    merchant_name VARCHAR(128),
    merchant_mcc VARCHAR(32),
    merchant_category VARCHAR(64),
    merchant_city VARCHAR(64),

    -- Bronze Metadata
    sys_batch_id VARCHAR(64),
    sys_source_system VARCHAR(128),
    sys_source_file_name VARCHAR(256),
    sys_record_hash VARCHAR(64),
    sys_ingested_at TIMESTAMP_NTZ(3),

    -- Intermediate Metadata
    status_record VARCHAR(10),
    sys_validation_error_count NUMBER,
    sys_validation_rule_version VARCHAR,
    sys_source_database VARCHAR,
    sys_source_schema VARCHAR,
    sys_source_table VARCHAR,
    sys_validation_view VARCHAR,

    -- Silver Stream Metadata
    STREAM_ACTION VARCHAR(10),
    STREAM_ISUPDATE BOOLEAN,
    STREAM_ROW_ID VARCHAR(64),

    -- Task Processing Metadata
    sys_processed_at TIMESTAMP_LTZ,
    sys_processed_by VARCHAR,
    sys_processed_role VARCHAR,
    sys_warehouse VARCHAR,
    sys_task_name VARCHAR,
    sys_task_run_id VARCHAR,
    sys_scheduled_at TIMESTAMP_LTZ
);
-- VERIFY TABLE STRUCTURE
DESC TABLE APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL;

-- VERIFY TABLE COUNT
SELECT COUNT(*) AS SILVER_TOTAL_RECORDS
FROM APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL;

-- VERIFY TABLE COLUMNS
SELECT
    COLUMN_NAME,
    DATA_TYPE,
    ORDINAL_POSITION
FROM APBB_BANK.INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = 'SILVER'
AND TABLE_NAME = 'CBS_TRANSACTION_WIDE_SIL'
ORDER BY ORDINAL_POSITION;

--====================================================
------------------create quarantine tale--------------======================================================
CREATE SCHEMA IF NOT EXISTS APBB_BANK.QURANTINE;

CREATE OR REPLACE TABLE APBB_BANK.QURANTINE.CBS_TRANSACTION_QUARANTINE (
    transaction_id VARCHAR(32),
    transaction_ts TIMESTAMP_NTZ(3),
    value_date DATE,
    txn_type VARCHAR(100),
    debit_credit VARCHAR(10),
    amount NUMBER(19,6),
    currency_code VARCHAR(10),
    channel_code VARCHAR(32),
    counterparty VARCHAR(256),
    description VARCHAR(1000),
    reference_no VARCHAR(128),
    status VARCHAR(32),
    balance_after NUMBER(19,6),
    source_sequence NUMBER(38,0),
    fee_amount NUMBER(19,6),
    tax_amount NUMBER(19,6),
    account_id VARCHAR(32),
    account_number_masked VARCHAR(32),
    account_type VARCHAR(32),
    account_status VARCHAR(32),
    account_open_date DATE,
    product_code VARCHAR(32),
    product_name VARCHAR(128),
    product_category VARCHAR(64),
    product_type VARCHAR(64),
    branch_code VARCHAR(32),
    branch_name VARCHAR(128),
    branch_ifsc VARCHAR(32),
    branch_city VARCHAR(64),
    branch_state VARCHAR(32),
    branch_region VARCHAR(32),
    customer_id VARCHAR(32),
    customer_name VARCHAR(128),
    customer_gender VARCHAR(16),
    customer_dob DATE,
    customer_pan_masked VARCHAR(32),
    customer_occupation VARCHAR(128),
    customer_annual_income NUMBER(19,6),
    customer_segment VARCHAR(32),
    customer_risk_rating VARCHAR(32),
    customer_kyc_status VARCHAR(32),
    customer_mobile VARCHAR(32),
    customer_email VARCHAR(256),
    customer_address_line1 VARCHAR(256),
    customer_city VARCHAR(64),
    customer_state VARCHAR(32),
    customer_postal_code VARCHAR(16),
    customer_since DATE,
    merchant_id VARCHAR(32),
    merchant_name VARCHAR(128),
    merchant_mcc VARCHAR(32),
    merchant_category VARCHAR(64),
    merchant_city VARCHAR(64),
    sys_batch_id VARCHAR(64),
    sys_source_system VARCHAR(128),
    sys_source_file_name VARCHAR(256),
    sys_record_hash VARCHAR(64),
    sys_ingested_at TIMESTAMP_NTZ(3),

    -- Original raw values for failed conversions
    transaction_ts_original VARCHAR,
    value_date_original VARCHAR,
    amount_original VARCHAR,
    balance_after_original VARCHAR,
    source_sequence_original VARCHAR,
    fee_amount_original VARCHAR,
    tax_amount_original VARCHAR,
    account_open_date_original VARCHAR,
    customer_dob_original VARCHAR,
    customer_annual_income_original VARCHAR,
    customer_since_original VARCHAR,

    invalid_reason VARCHAR,
    status_record VARCHAR,
    quarantine_processed_at TIMESTAMP_LTZ,
    REPROCESS_STATUS VARCHAR(20) DEFAULT 'PENDING',
    REPROCESS_BATCH_ID,
     STREAM_ACTION VARCHAR(10),
    STREAM_ISUPDATE BOOLEAN,
    STREAM_ROW_ID VARCHAR(64)
);

---==========================================
------------create scd custommmer gold table ----------------
--==========================================

create or replace table apbb_bank.gold.dim_customer_scd2 (
customer_sk varchar(64) primary key,
customer_id varchar(32), customer_name varchar(128),
customer_gender varchar(16), customer_dob date,
customer_pan_masked varchar(32), customer_occupation varchar(128),
customer_annual_income number(19,6), customer_segment varchar(32),
customer_risk_rating varchar(32), customer_kyc_status varchar(32),
customer_mobile varchar(32), customer_email varchar(256),
customer_address_line1 varchar(256), customer_city varchar(64),
customer_state varchar(32), customer_postal_code varchar(16),
customer_since date, attr_hash varchar(64),
valid_from timestamp_ntz(3), valid_to timestamp_ntz(3),
is_active boolean, sys_batch_id varchar(64),
sys_source_system varchar(128), sys_ingested_at timestamp_ntz(3),
sys_updated_at timestamp_ntz(3),
 METADATA$ACTION VARCHAR,
    METADATA$ISUPDATE BOOLEAN,
    METADATA$ROW_ID VARCHAR
);

--===============================================
------------------create table gold-------------
--================================================
USE ROLE ACCOUNTADMIN;
create or replace table apbb_bank.gold.dim_branch (
    branch_sk varchar(64) primary key,
    branch_code varchar(32),
    branch_name varchar(128),
    branch_ifsc varchar(32),
    branch_city varchar(64),
    branch_state varchar(64),
    branch_region varchar(64),
    sys_batch_id varchar(64),
    sys_source_system varchar(128),
    sys_ingested_at timestamp_ntz(3),
    sys_updated_at timestamp_ntz(3),
     METADATA$ACTION VARCHAR,
    METADATA$ISUPDATE BOOLEAN,
    METADATA$ROW_ID VARCHAR
);
--===============================================
------------------create table fact gold-------------
--================================================
USE ROLE ACCOUNTADMIN;
USE DATABASE APBB_BANK;
USE SCHEMA GOLD;

-- 1. Fact Table
CREATE OR REPLACE TABLE apbb_bank.gold.fact_cbs_transaction (
    transaction_id varchar(64) primary key,
    transaction_ts timestamp_ntz(3),
    value_date date,
    txn_type varchar(32),
    debit_credit varchar(16),
    amount number(19,6),
    currency_code varchar(16),
    channel_code varchar(32),
    counterparty varchar(256),
    description varchar(512),
    reference_no varchar(64),
    status varchar(32),
    balance_after number(19,6),
    source_sequence number(38,0),
    fee_amount number(19,6),
    tax_amount number(19,6),
    customer_sk varchar(64),
    branch_sk varchar(64),
    customer_id varchar(32),
    account_id varchar(32),
    account_number_masked varchar(64),
    account_type varchar(32),
    account_status varchar(32),
    account_open_date date,
    product_code varchar(32),
    product_name varchar(128),
    product_category varchar(64),
    product_type varchar(64),
    branch_code varchar(32),
    branch_name varchar(128),
    branch_ifsc varchar(32),
    branch_city varchar(64),
    branch_state varchar(64),
    branch_region varchar(64),
    merchant_id varchar(32),
    merchant_name varchar(128),
    merchant_mcc varchar(16),
    merchant_category varchar(64),
    merchant_city varchar(64),
    sys_batch_id varchar(64),
    sys_source_system varchar(128),
    sys_ingested_at timestamp_ntz(3),
    sys_updated_at timestamp_ntz(3),
    foreign key (customer_sk)
        references apbb_bank.gold.dim_customer_scd2(customer_sk),
    foreign key (branch_sk)
        references apbb_bank.gold.dim_branch(branch_sk),
         METADATA$ACTION VARCHAR,
    METADATA$ISUPDATE BOOLEAN,
    METADATA$ROW_ID VARCHAR
);




-------truncate table for fresh load----
truncate table APBB_BANK.LANDING.CBS_TRANSACTION_WIDE;
truncate table apbb_bank.bronze.cbs_transaction_wide;
truncate table APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL;
truncate table APBB_BANK.Qurantine.CBS_TRANSACTION_QUARANTINE;
truncate table apbb_bank.gold.dim_customer_scd2;
truncate table apbb_bank.gold.dim_branch;
truncate table apbb_bank.gold.fact_cbs_transaction ;


-------------------------------------------------------------------
-- 1. Check All Snowpipes
SHOW PIPES IN SCHEMA APBB_BANK.LANDING;

-- 2. Check CBS Snowpipe Status
SELECT SYSTEM$PIPE_STATUS('APBB_BANK.LANDING.PIPE_CBS_TRANSACTION');

-- 3. Check All Tasks
SHOW TASKS IN DATABASE APBB_BANK;

-- 4. Check All Streams
SHOW STREAMS IN DATABASE APBB_BANK;

-- 5. Check Bronze Stream
SELECT SYSTEM$STREAM_HAS_DATA('APBB_BANK.BRONZE.STM_CBS');

-- 6. Check Silver Stream
SELECT SYSTEM$STREAM_HAS_DATA('APBB_BANK.INTERMEDIATE.STM_CBS_SILVER');

-- 7. Check Gold Stream
SELECT SYSTEM$STREAM_HAS_DATA('APBB_BANK.GOLD.STM_CBS_CUSTOMER_SCD2');

-- 8. Check Task Execution History
SELECT NAME,STATE,ERROR_CODE,ERROR_MESSAGE,
SCHEDULED_TIME,COMPLETED_TIME
FROM TABLE(APBB_BANK.INFORMATION_SCHEMA.TASK_HISTORY(RESULT_LIMIT=>100))
ORDER BY SCHEDULED_TIME DESC;

-- 9. Check Snowpipe Load History
SELECT FILE_NAME,STATUS,ROW_COUNT,ROW_PARSED,
ERROR_COUNT,LAST_LOAD_TIME
FROM TABLE(APBB_BANK.INFORMATION_SCHEMA.COPY_HISTORY(
TABLE_NAME=>'APBB_BANK.LANDING.CBS_TRANSACTION_WIDE',
START_TIME=>DATEADD('DAY',-1,CURRENT_TIMESTAMP())))
ORDER BY LAST_LOAD_TIME DESC;



---------------------------------------------------------------

-- 1. Suspend All CBS Tasks
ALTER TASK APBB_BANK.GOLD.TSK_CBS SUSPEND;
ALTER TASK APBB_BANK.GOLD.TSK_CBS_SILVER SUSPEND;
ALTER TASK APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2 SUSPEND;

-- 2. Resume Snowpipe
ALTER PIPE APBB_BANK.LANDING.PIPE_CBS_TRANSACTION
SET PIPE_EXECUTION_PAUSED=FALSE;

-- 3. Resume Tasks (Child First, Parent Last)
ALTER TASK APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2 RESUME;
ALTER TASK APBB_BANK.GOLD.TSK_CBS_QUARANTINE RESUME;
ALTER TASK APBB_BANK.GOLD.TSK_CBS_SILVER RESUME;
ALTER TASK APBB_BANK.GOLD.TSK_CBS RESUME;

-- 4. Check Snowpipe, Tasks and Streams
SELECT SYSTEM$PIPE_STATUS('APBB_BANK.LANDING.PIPE_CBS_TRANSACTION');
SHOW TASKS IN DATABASE APBB_BANK;
SHOW STREAMS IN DATABASE APBB_BANK;

-- NOW UPLOAD CSV WITH NEW FILE NAME IN ADLS

-- 5. Check All Layer Counts After Processing
SELECT 'LANDING' AS LAYER,COUNT(*) AS RECORD_COUNT
FROM APBB_BANK.LANDING.CBS_TRANSACTION_WIDE
UNION ALL
SELECT 'BRONZE',COUNT(*)
FROM APBB_BANK.BRONZE.CBS_TRANSACTION_WIDE
UNION ALL
SELECT 'INTERMEDIATE',COUNT(*)
FROM APBB_BANK.INTERMEDIATE.VW_CBS_VALIDATION
UNION ALL
SELECT 'SILVER',COUNT(*)
FROM APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL
UNION ALL
SELECT 'GOLD',COUNT(*)
FROM APBB_BANK.GOLD.DIM_CUSTOMER_SCD2;

-- 6. Check Task History
SELECT NAME,STATE,ERROR_MESSAGE,SCHEDULED_TIME
FROM TABLE(APBB_BANK.INFORMATION_SCHEMA.TASK_HISTORY(RESULT_LIMIT=>100))
WHERE NAME IN ('TSK_CBS','TSK_CBS_SILVER','TSK_DIM_CUSTOMER_SCD2')
ORDER BY SCHEDULED_TIME DESC;


------------------------------------------------------------------------------------------------------------------
-------------Fix date 1/1/2027 the issue is that the data is not being consumed by the downstream---
------------------------------------------------------------------------------------------------------------------
-- =====================================================================
-- 0. PRE-CHECK / DO NOT RUN FULL 0.tables.sql (HAS 7 TRUNCATE TABLE)
-- =====================================================================
-- 3.silver.sql: Already clean (no EXECUTE TASK on child task at end).
-- 0.tables.sql & 4.qurantine.sql: CBS_TRANSACTION_QUARANTINE uses METADATA$*
--   columns; align ON / INSERT ALL BY NAME aliases if you get column errors.
-- 5.SCD@_customer_gold.sql: Line 2 SUSPEND is commented, and child task
--   TSK_DIM_CUSTOMER_SCD2 resume is missing at the end.

-- =====================================================================
-- 1. SUSPEND TASK GRAPH (Before updating/re-running task definitions)
-- =====================================================================
ALTER TASK APBB_BANK.GOLD.TSK_CBS SUSPEND;
ALTER TASK APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2 SUSPEND;
ALTER TASK APBB_BANK.GOLD.TSK_CBS_QUARANTINE SUSPEND;
ALTER TASK APBB_BANK.GOLD.TSK_CBS_SILVER SUSPEND;

-- =====================================================================
-- 2. APPLY REQUIRED FIXES IN WORKSPACE FILES (Manual / Exact Edits)
-- =====================================================================
-- In 5.SCD@_customer_gold.sql:
--   a) Uncomment line 2 -> ALTER TASK APBB_BANK.GOLD.TSK_CBS SUSPEND;
--   b) Add before final root resume -> ALTER TASK APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2 RESUME;
-- In 4.qurantine.sql (if MERGE fails on metadata/alias names):
--   Ensure MERGE ON and INSERT ALL BY NAME match CBS_TRANSACTION_QUARANTINE columns.

-- =====================================================================
-- 3. RESUME PIPE & FULL TASK GRAPH (Child First -> Root Last)
-- =====================================================================
ALTER PIPE APBB_BANK.LANDING.PIPE_CBS_TRANSACTION SET PIPE_EXECUTION_PAUSED = FALSE;

ALTER TASK APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2 RESUME;
ALTER TASK APBB_BANK.GOLD.TSK_CBS_QUARANTINE RESUME;
ALTER TASK APBB_BANK.GOLD.TSK_CBS_SILVER RESUME;
ALTER TASK APBB_BANK.GOLD.TSK_CBS RESUME;

-- Alternative:
-- SELECT SYSTEM$TASK_DEPENDENTS_ENABLE('APBB_BANK.GOLD.TSK_CBS');

-- =====================================================================
-- 4. TRIGGER ONLY THE ROOT TASK
-- =====================================================================
EXECUTE TASK APBB_BANK.GOLD.TSK_CBS;

-- =====================================================================
-- 5. VERIFY COUNTS, STREAMS, TASKS & ERRORS
-- =====================================================================
SELECT SYSTEM$PIPE_STATUS('APBB_BANK.LANDING.PIPE_CBS_TRANSACTION');
SHOW TASKS IN DATABASE APBB_BANK;
SHOW STREAMS IN DATABASE APBB_BANK;

SELECT 'LANDING' AS LAYER, COUNT(*) AS CNT FROM APBB_BANK.LANDING.CBS_TRANSACTION_WIDE
UNION ALL SELECT 'BRONZE', COUNT(*) FROM APBB_BANK.BRONZE.CBS_TRANSACTION_WIDE
UNION ALL SELECT 'INTERMEDIATE', COUNT(*) FROM APBB_BANK.INTERMEDIATE.VW_CBS_VALIDATION
UNION ALL SELECT 'SILVER', COUNT(*) FROM APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL
UNION ALL SELECT 'QUARANTINE', COUNT(*) FROM APBB_BANK.QURANTINE.CBS_TRANSACTION_QUARANTINE
UNION ALL SELECT 'GOLD_SCD2', COUNT(*) FROM APBB_BANK.GOLD.DIM_CUSTOMER_SCD2;

SELECT NAME, STATE, ERROR_CODE, ERROR_MESSAGE, SCHEDULED_TIME, COMPLETED_TIME
FROM TABLE(APBB_BANK.INFORMATION_SCHEMA.TASK_HISTORY(RESULT_LIMIT => 100))
WHERE NAME IN ('TSK_CBS', 'TSK_CBS_SILVER', 'TSK_CBS_QUARANTINE', 'TSK_DIM_CUSTOMER_SCD2')
ORDER BY SCHEDULED_TIME DESC;


-- =====================================================================
-- 1. 5.SCD@_customer_gold.sql — Line 2 uncomment karo
-- =====================================================================
ALTER TASK APBB_BANK.GOLD.TSK_CBS SUSPEND;

-- =====================================================================
-- 2. 5.SCD@_customer_gold.sql — File ke end mein add karo
-- =====================================================================
ALTER TASK APBB_BANK.GOLD.TSK_DIM_CUSTOMER_SCD2 RESUME;

-- =====================================================================
-- 3. 4.qurantine.sql — Column naming align karo (METADATA$* vs STREAM_*)
-- =====================================================================
-- Note: 0.tables.sql mein CBS_TRANSACTION_QUARANTINE ke metadata columns
-- METADATA$ACTION, METADATA$ISUPDATE, METADATA$ROW_ID hain.
-- Agar 4.qurantine.sql mein USING subquery ya ON clause mismatch ho,
-- to dono taraf ek hi column naming rakho.

-- =====================================================================
-- 4. 0.tables.sql — Full file RUN MAT KARO (7 TRUNCATE TABLE hain)
-- =====================================================================