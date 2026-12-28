CREATE OR REPLACE STREAM apbb_bank.bronze.stm_cbs
    ON TABLE apbb_bank.landing.cbs_transaction_wide
    APPEND_ONLY = TRUE
    SHOW_INITIAL_ROWS = TRUE;


CREATE OR REPLACE TASK APBB_BANK.GOLD.TSK_CBS
    WAREHOUSE = COMPUTE_WH
    WHEN SYSTEM$STREAM_HAS_DATA(
        'APBB_BANK.BRONZE.STM_CBS')
AS
    INSERT INTO apbb_bank.bronze.cbs_transaction_wide
    SELECT * FROM apbb_bank.bronze.stm_cbs;

ALTER TASK APBB_BANK.GOLD.TSK_CBS RESUME;
--ALTER TASK APBB_BANK.GOLD.TSK_CBS suspend;

-- Task को तुरंत चलाना हो तो:
EXECUTE TASK APBB_BANK.GOLD.TSK_CBS;

SELECT SYSTEM$STREAM_HAS_DATA('apbb_bank.bronze.stm_cbs')
    AS cbs_bronze_stream_has_data;


--for initial run--
--EXECUTE TASK APBB_BANK.GOLD.TSK_CBS AWAIT;

SELECT * FROM apbb_bank.bronze.cbs_transaction_wide;
select * from APBB_BANK.LANDING.CBS_TRANSACTION_WIDE