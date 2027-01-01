    --create table silver--
    
    CREATE TABLE IF NOT EXISTS
APBB_BANK.SILVER.ATM_TRANSACTION_WIDE_SIL
(
    atm_txn_id              VARCHAR,
    txn_ts                  TIMESTAMP_NTZ,
    txn_type                VARCHAR,
    amount                  NUMBER(19,6),
    fee_amount              NUMBER(19,6),
    response_code           VARCHAR,
    status                  VARCHAR,
    atm_id                  VARCHAR,
    atm_location_name       VARCHAR,
    atm_city                VARCHAR,
    atm_state               VARCHAR,
    atm_latitude            NUMBER(19,6),
    atm_longitude           NUMBER(19,6),
    atm_cash_capacity       NUMBER(38,0),
    atm_branch_code         VARCHAR,
    atm_status              VARCHAR,
    atm_branch_name         VARCHAR,
    card_id                 VARCHAR,
    card_masked_pan         VARCHAR,
    account_id              VARCHAR,
    account_number_masked   VARCHAR,
    account_type            VARCHAR,
    account_status          VARCHAR,
    account_open_date       DATE,
    customer_id             VARCHAR,
    customer_name           VARCHAR,
    customer_mobile         VARCHAR,
    home_branch_code        VARCHAR,
    home_branch_name        VARCHAR,
    sys_batch_id            VARCHAR,
    sys_source_system       VARCHAR,
    sys_source_file_name    VARCHAR,
    sys_record_hash         VARCHAR,
    sys_ingested_at         TIMESTAMP_NTZ
);
    ---create table gold--
    
    USE ROLE ACCOUNTADMIN;
    USE DATABASE APBB_BANK;
    CREATE SCHEMA IF NOT EXISTS APBB_BANK.GOLD;
    
    -- Customer dimension: one row per customer
    -- (a materialized view cannot use DISTINCT or window functions,
    --  so GROUP BY with MAX picks one value per customer)
    CREATE OR REPLACE MATERIALIZED VIEW APBB_BANK.GOLD.DIM_CUSTOMER AS
    SELECT
        customer_id,
        MAX(customer_name)     AS customer_name,
        MAX(customer_mobile)   AS customer_mobile,
        MAX(home_branch_code)  AS home_branch_code,
        MAX(home_branch_name)  AS home_branch_name
    FROM APBB_BANK.SILVER.ATM_TRANSACTION_WIDE_Sil
    GROUP BY customer_id;
    
    
    
    --create table dim.table
        atm_id                  VARCHAR,
        atm_location_name       VARCHAR,
        atm_city                VARCHAR,
        atm_state               VARCHAR,
        atm_latitude            NUMBER(19,6),
        atm_longitude           NUMBER(19,6),
        atm_cash_capacity       NUMBER(38,0),
        atm_branch_code         VARCHAR,
        atm_status              VARCHAR,
        atm_branch_name         VARCHAR,
