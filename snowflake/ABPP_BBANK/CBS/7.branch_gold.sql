create or replace stream  apbb_bank.gold.stm_cbs_branch
    on table apbb_bank.silver.cbs_transaction_wide_sil
    show_initial_rows = true;

create or replace task apbb_bank.gold.tsk_dim_branch
    warehouse = compute_wh
    after apbb_bank.gold.tsk_cbs_silver
    when system$stream_has_data('apbb_bank.gold.stm_cbs_branch')
as
merge into apbb_bank.gold.dim_branch as target_branch
using (
    select upper(trim(branch_code)) as branch_code,
           branch_name,
           upper(trim(branch_ifsc)) as branch_ifsc,
           branch_city,
           branch_state,
           branch_region,
           sys_batch_id,
           sys_source_system,
           sys_ingested_at
    from apbb_bank.gold.stm_cbs_branch
    where metadata$action = 'INSERT'
      and nullif(trim(branch_code), '') is not null
      and nullif(trim(branch_ifsc), '') is not null
    qualify row_number() over (
        partition by upper(trim(branch_code)), upper(trim(branch_ifsc))
        order by transaction_ts desc nulls last,
                 sys_ingested_at desc nulls last,
                 transaction_id desc nulls last
    ) = 1
) as source_branch
on  target_branch.branch_code = source_branch.branch_code
and target_branch.branch_ifsc = source_branch.branch_ifsc

when not matched then insert (
    branch_sk,
    branch_code,
    branch_name,
    branch_ifsc,
    branch_city,
    branch_state,
    branch_region,
    sys_batch_id,
    sys_source_system,
    sys_ingested_at,
    sys_updated_at
) values (
    sha2(source_branch.branch_code || '|' || source_branch.branch_ifsc, 256),
    source_branch.branch_code,
    source_branch.branch_name,
    source_branch.branch_ifsc,
    source_branch.branch_city,
    source_branch.branch_state,
    source_branch.branch_region,
    source_branch.sys_batch_id,
    source_branch.sys_source_system,
    source_branch.sys_ingested_at,
    current_timestamp()::timestamp_ntz(3)
);

alter task apbb_bank.gold.tsk_dim_branch resume