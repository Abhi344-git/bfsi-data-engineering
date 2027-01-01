COMPLETE ERROR LIST – CBS DATA ENGINEERING PROJECT

1. 0.tables.sql – LINE 263
   REPROCESS_BATCH_ID column has no datatype.
   CREATE TABLE statement will fail.

2. 0.tables.sql – LINES 365–371
   FACT_CBS_TRANSACTION table constraints are declared before the METADATA$ACTION, METADATA$ISUPDATE and METADATA$ROW_ID columns.
   Move all column definitions before table-level foreign key constraints.

3. 0.tables.sql – LINES 377–384
   Seven TRUNCATE TABLE statements delete existing data.
   Running the complete file again will clear Landing, Bronze, Silver, Quarantine and Gold data.

4. landing_config.sql
   Stage and Snowpipe definitions reference FORMAT_CSV_HEADER, but the file creates FORMAT_CSV_TEST.
   The referenced format is not created in this script.

5. 1.bronze.sql – LINES 34–54
   Bronze task inserts stream records without transaction_id deduplication.
   Duplicate transaction records can enter Bronze.

6. 2.intermediate_logic.sql – LINES 83–105
   Validation checks only transaction_id, transaction_ts, amount, debit_credit, status and account_id.
   Other converted fields can become NULL without being marked invalid.

7. 3.silver.sql – LINES 60–69
   Deduplication is performed inside the current stream batch only.
   It does not independently remove duplicates already present in Silver.

8. 4.qurantine.sql – LINES 38–84
   Source uses S.* and INSERT ALL BY NAME.
   Source and Quarantine target columns do not match:
   - Source has ORIGINAL_RECORD and VALIDATION_ERRORS, which are absent from the target.
   - Source has VALIDATION_ERROR, while target has INVALID_REASON.
   - Source includes validation metadata columns that are not defined in the target.
   INSERT ALL BY NAME can fail because of this mismatch.

9. 5.SCD@_customer_gold.sql – LINES 73–79
   ROW_NUMBER keeps only one latest record per CUSTOMER_ID in each stream batch.
   Multiple customer changes in the same batch will not all be preserved.
   Complete SCD Type 2 history can be lost.

10. 5.SCD@_customer_gold.sql – LINES 150–183
    SCD2 stores stream metadata in METADATA$ACTION, METADATA$ISUPDATE and METADATA$ROW_ID target columns.
    These are application-defined target columns, not automatically maintained stream metadata.
    Their mapping should be reviewed and kept consistent.

11. 6.fact_dim.sql
    DT_FACT_CUSTOMER_TRANSACTION contains CUSTOMER_ID and BRANCH_CODE.
    It does not contain CUSTOMER_SK or BRANCH_SK.
    Therefore, it does not match the physical FACT_CBS_TRANSACTION design.

12. 6.fact_dim.sql AND 7.branch_gold.sql
    Both scripts CREATE OR REPLACE the same object:
    APBB_BANK.GOLD.DT_DIM_BRANCH
    Running one after the other replaces the previous definition.
    The two definitions also have different output columns.

13. 7.branch_gold.sql
    Creates DT_DIM_BRANCH but does not populate the existing physical DIM_BRANCH table.
    The physical Fact table's BRANCH_SK relationship is therefore not established by this script.

14. 6.fact_dim.sql
    Dynamic Fact table is not joined to DIM_CUSTOMER_SCD2 or DIM_BRANCH.
    Customer_SK and Branch_SK lookups are missing.

15. 8 Qurantine to silver process.sql – LINES 41–93
    Reprocessing maps only a small subset of transaction columns.
    The remaining Silver business columns are not inserted or updated.
    Reprocessed records can therefore have incomplete data.

16. 8 Qurantine to silver process.sql
    REPROCESS_BATCH_ID is hardcoded as REPROCESS_20270101_001.
    Reusing the script can mix records from different manual reprocessing runs.

17. GOLD LAYER – OVERALL
    Physical tables and Dynamic Tables are being maintained as separate designs.
    There is no complete, consistent flow connecting:
    DIM_CUSTOMER_SCD2
    DIM_BRANCH
    FACT_CBS_TRANSACTION
    DT_FACT_CUSTOMER_TRANSACTION
    DT_DIM_BRANCH
    DT_CUSTOMER_TRANSACTION_SUMMARY

18. TASK DEPENDENCY – OVERALL
    Task creation, suspension and resumption are spread across multiple scripts.
    Running scripts independently can leave the task graph suspended or cause tasks to be resumed before their dependencies are configured.

END OF ERROR LIST