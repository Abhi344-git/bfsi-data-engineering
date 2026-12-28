CREATE or replace SCHEMA apbb_bank.bronze;

create or replace table apbb_bank.bronze.cbs_transaction_wide (
    transaction_id varchar(32), transaction_ts timestamp_ntz(3), value_date date,
    txn_type varchar(100), debit_credit varchar(10), amount varchar(32),
    currency_code varchar(10), channel_code varchar(32), counterparty varchar(256),
    description varchar(1000), reference_no varchar(128), status varchar(32),
    balance_after number(19,6), source_sequence bigint, fee_amount number(19,6),
    tax_amount number(19,6), account_id varchar(32), account_number_masked varchar(32),
    account_type varchar(32), account_status varchar(32), account_open_date date,
    product_code varchar(32), product_name varchar(128), product_category varchar(64),
    product_type varchar(64), branch_code varchar(32), branch_name varchar(128),
    branch_ifsc varchar(32), branch_city varchar(64), branch_state varchar(32),
    branch_region varchar(32), customer_id varchar(32), customer_name varchar(128),
    customer_gender varchar(16), customer_dob date, customer_pan_masked varchar(32),
    customer_occupation varchar(128), customer_annual_income number(19,6),
    customer_segment varchar(32), customer_risk_rating varchar(32),
    customer_kyc_status varchar(32), customer_mobile varchar(32), customer_email varchar(256),
    customer_address_line1 varchar(256), customer_city varchar(64), customer_state varchar(32),
    customer_postal_code varchar(16), customer_since date, merchant_id varchar(32),
    merchant_name varchar(128), merchant_mcc varchar(32), merchant_category varchar(64),
    merchant_city varchar(64), sys_batch_id varchar(64), sys_source_system varchar(128),
    sys_source_file_name varchar(256), sys_record_hash varchar(64), sys_ingested_at timestamp_ntz(3),
    stream_action varchar(10), stream_isupdate boolean, stream_row_id varchar(64)
);
--========================================================
----create tale for silver --
--======================================================
CREATE OR REPLACE TABLE APBB_BANK.SILVER.CBS_TRANSACTION_WIDE_SIL (
    transaction_id VARCHAR(32), transaction_ts TIMESTAMP_NTZ(3), value_date DATE,
    txn_type VARCHAR(100), debit_credit VARCHAR(10), amount NUMBER(19,6),
    currency_code VARCHAR(10), channel_code VARCHAR(32), counterparty VARCHAR(256),
    description VARCHAR(1000), reference_no VARCHAR(128), status VARCHAR(32),
    balance_after NUMBER(19,6), source_sequence NUMBER(38,0), fee_amount NUMBER(19,6),
    tax_amount NUMBER(19,6), account_id VARCHAR(32), account_number_masked VARCHAR(32),
    account_type VARCHAR(32), account_status VARCHAR(32), account_open_date DATE,
    product_code VARCHAR(32), product_name VARCHAR(128), product_category VARCHAR(64),
    product_type VARCHAR(64), branch_code VARCHAR(32), branch_name VARCHAR(128),
    branch_ifsc VARCHAR(32), branch_city VARCHAR(64), branch_state VARCHAR(32),
    branch_region VARCHAR(32), customer_id VARCHAR(32), customer_name VARCHAR(128),
    customer_gender VARCHAR(16), customer_dob DATE, customer_pan_masked VARCHAR(32),
    customer_occupation VARCHAR(128), customer_annual_income NUMBER(19,6),
    customer_segment VARCHAR(32), customer_risk_rating VARCHAR(32),
    customer_kyc_status VARCHAR(32), customer_mobile VARCHAR(32), customer_email VARCHAR(256),
    customer_address_line1 VARCHAR(256), customer_city VARCHAR(64), customer_state VARCHAR(32),
    customer_postal_code VARCHAR(16), customer_since DATE, merchant_id VARCHAR(32),
    merchant_name VARCHAR(128), merchant_mcc VARCHAR(32), merchant_category VARCHAR(64),
    merchant_city VARCHAR(64),

    -- Metadata
    sys_batch_id VARCHAR(64), sys_source_system VARCHAR(128),
    sys_source_file_name VARCHAR(256), sys_record_hash VARCHAR(64),
    sys_ingested_at TIMESTAMP_NTZ(3),

    -- Intermediate Metadata
    status_record VARCHAR(10),
    sys_validation_error_count NUMBER,
    sys_validation_rule_version VARCHAR,
    sys_source_database VARCHAR,
    sys_source_schema VARCHAR,
    sys_source_table VARCHAR,
    sys_validation_view VARCHAR,

    -- Task and Processing Metadata
    sys_processed_at TIMESTAMP_LTZ,
    sys_processed_by VARCHAR,
    sys_processed_role VARCHAR,
    sys_warehouse VARCHAR,
    sys_task_name VARCHAR,
    sys_task_run_id VARCHAR,
    sys_scheduled_at TIMESTAMP_LTZ,
     METADATA$ACTION VARCHAR,
    METADATA$ISUPDATE BOOLEAN,
    METADATA$ROW_ID VARCHAR,
);
--====================================================
------------------create quarantine tale--------------======================================================
CREATE or replace TABLE  APBB_BANK.Qurantine.CBS_TRANSACTION_QUARANTINE (
    transaction_id                    VARCHAR(32),
    transaction_ts                    TIMESTAMP_NTZ(3),
    value_date                        DATE,
    txn_type                          VARCHAR(100),
    debit_credit                      VARCHAR(10),
    amount                            NUMBER(19,6),
    currency_code                     VARCHAR(10),
    channel_code                      VARCHAR(32),
    counterparty                      VARCHAR(256),
    description                       VARCHAR(1000),
    reference_no                      VARCHAR(128),
    status                            VARCHAR(32),
    balance_after                     NUMBER(19,6),
    source_sequence                   NUMBER(38,0),
    fee_amount                        NUMBER(19,6),
    tax_amount                        NUMBER(19,6),
    account_id                        VARCHAR(32),
    account_number_masked             VARCHAR(32),
    account_type                      VARCHAR(32),
    account_status                    VARCHAR(32),
    account_open_date                 DATE,
    product_code                      VARCHAR(32),
    product_name                      VARCHAR(128),
    product_category                  VARCHAR(64),
    product_type                      VARCHAR(64),
    branch_code                       VARCHAR(32),
    branch_name                       VARCHAR(128),
    branch_ifsc                       VARCHAR(32),
    branch_city                       VARCHAR(64),
    branch_state                      VARCHAR(32),
    branch_region                     VARCHAR(32),
    customer_id                       VARCHAR(32),
    customer_name                     VARCHAR(128),
    customer_gender                   VARCHAR(16),
    customer_dob                      DATE,
    customer_pan_masked               VARCHAR(32),
    customer_occupation               VARCHAR(128),
    customer_annual_income             NUMBER(19,6),
    customer_segment                  VARCHAR(32),
    customer_risk_rating              VARCHAR(32),
    customer_kyc_status               VARCHAR(32),
    customer_mobile                   VARCHAR(32),
    customer_email                    VARCHAR(256),
    customer_address_line1             VARCHAR(256),
    customer_city                     VARCHAR(64),
    customer_state                    VARCHAR(32),
    customer_postal_code              VARCHAR(16),
    customer_since                    DATE,
    merchant_id                       VARCHAR(32),
    merchant_name                     VARCHAR(128),
    merchant_mcc                      VARCHAR(32),
    merchant_category                 VARCHAR(64),
    merchant_city                     VARCHAR(64),
    sys_batch_id                      VARCHAR(64),
    sys_source_system                 VARCHAR(128),
    sys_source_file_name              VARCHAR(256),
    sys_record_hash                   VARCHAR(64),
    sys_ingested_at                   TIMESTAMP_NTZ(3),

    transaction_ts_original           VARCHAR,
    value_date_original               VARCHAR,
    amount_original                   VARCHAR,
    balance_after_original            VARCHAR,
    source_sequence_original          VARCHAR,
    fee_amount_original               VARCHAR,
    tax_amount_original               VARCHAR,
    account_open_date_original        VARCHAR,
    customer_dob_original             VARCHAR,
    customer_annual_income_original   VARCHAR,
    customer_since_original           VARCHAR,
    invalid_reason                    VARCHAR,
    status_record                     VARCHAR,
    quarantine_processed_at           TIMESTAMP_LTZ,
     METADATA$ACTION VARCHAR,
    METADATA$ISUPDATE BOOLEAN,
    METADATA$ROW_ID VARCHAR,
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
    METADATA$ROW_ID VARCHAR,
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
    METADATA$ROW_ID VARCHAR,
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
    METADATA$ROW_ID VARCHAR,
);


