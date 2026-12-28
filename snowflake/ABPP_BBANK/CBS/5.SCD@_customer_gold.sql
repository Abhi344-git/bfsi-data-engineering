create or replace stream apbb_bank.gold.stm_cbs_customer_scd2
on table apbb_bank.silver.cbs_transaction_wide_sil
show_initial_rows = true;


-- 3. suspend root task and customer task

-- root task name/schema should match your existing task graph
--alter task apbb_bank.bronze.tsk_cbs suspend;

--alter task if exists apbb_bank.gold.tsk_dim_customer_scd2 suspend;


-- 4. create task

create or replace task apbb_bank.gold.tsk_dim_customer_scd2
warehouse = compute_wh
after apbb_bank.gold.tsk_cbs_silver
when system$stream_has_data('apbb_bank.gold.stm_cbs_customer_scd2')
as

merge into apbb_bank.gold.dim_customer_scd2
using (

-- prepare source data
with source_data as (
select customer_id, customer_name, customer_gender,
customer_dob, customer_pan_masked, customer_occupation,
customer_annual_income, customer_segment, customer_risk_rating,
customer_kyc_status, customer_mobile, customer_email,
customer_address_line1, customer_city, customer_state,
customer_postal_code, customer_since,
transaction_ts::timestamp_ntz(3) as effective_from,
sys_batch_id, sys_source_system, sys_ingested_at,

md5(to_json(array_construct(
customer_name, customer_gender, customer_dob,
customer_pan_masked, customer_occupation,
customer_annual_income, customer_segment,
customer_risk_rating, customer_kyc_status,
customer_mobile, customer_email, customer_address_line1,
customer_city, customer_state, customer_postal_code,
customer_since
))) as attr_hash

from apbb_bank.gold.stm_cbs_customer_scd2
where metadata$action = 'INSERT'
and customer_id is not null
and transaction_ts is not null

qualify row_number() over (
partition by customer_id, transaction_ts::timestamp_ntz(3)
order by sys_ingested_at desc, transaction_id desc
) = 1
),


-- compare old and new customer records

changed_rows as (
select source_data.*,
dim_customer_scd2.customer_sk as old_customer_sk

from source_data
left join apbb_bank.gold.dim_customer_scd2
on source_data.customer_id = dim_customer_scd2.customer_id
and dim_customer_scd2.is_active = true

where dim_customer_scd2.customer_sk is null
or source_data.effective_from > dim_customer_scd2.valid_from

qualify coalesce(
lag(source_data.attr_hash) over (
partition by source_data.customer_id
order by source_data.effective_from
), dim_customer_scd2.attr_hash
) is distinct from source_data.attr_hash
),


-- calculate customer history dates

history_rows as (
select *,
lead(effective_from) over (
partition by customer_id order by effective_from
) as next_valid_from,

row_number() over (
partition by customer_id order by effective_from
) as version_number
from changed_rows
),

-- prepare update and insert records
merge_rows as (
select *, old_customer_sk as merge_key,
'update' as merge_action

from history_rows
where old_customer_sk is not null
and version_number = 1

union all

select *,
sha2(concat_ws('|', customer_id, attr_hash,
to_varchar(effective_from,'YYYY-MM-DD HH24:MI:SS.FF3')),256)
as merge_key,
'insert' as merge_action
from history_rows
)

select * from merge_rows
) as merge_source
on dim_customer_scd2.customer_sk = merge_source.merge_key

-- deactivate old customer record
when matched
and merge_source.merge_action = 'update'
and dim_customer_scd2.is_active = true

then update set
valid_to = merge_source.effective_from,
is_active = false,
sys_updated_at = current_timestamp()::timestamp_ntz(3)


-- insert new customer record
when not matched
and merge_source.merge_action = 'insert'

then insert (
customer_sk, customer_id, customer_name, customer_gender,
customer_dob, customer_pan_masked, customer_occupation,
customer_annual_income, customer_segment, customer_risk_rating,
customer_kyc_status, customer_mobile, customer_email,
customer_address_line1, customer_city, customer_state,
customer_postal_code, customer_since, attr_hash,
valid_from, valid_to, is_active, sys_batch_id,
sys_source_system, sys_ingested_at, sys_updated_at
)

values (
merge_source.merge_key, merge_source.customer_id,
merge_source.customer_name, merge_source.customer_gender,
merge_source.customer_dob, merge_source.customer_pan_masked,
merge_source.customer_occupation, merge_source.customer_annual_income,
merge_source.customer_segment, merge_source.customer_risk_rating,
merge_source.customer_kyc_status, merge_source.customer_mobile,
merge_source.customer_email, merge_source.customer_address_line1,
merge_source.customer_city, merge_source.customer_state,
merge_source.customer_postal_code, merge_source.customer_since,
merge_source.attr_hash, merge_source.effective_from,

coalesce(merge_source.next_valid_from,
'9999-12-31 23:59:59.999'::timestamp_ntz(3)),

merge_source.next_valid_from is null,
merge_source.sys_batch_id, merge_source.sys_source_system,
merge_source.sys_ingested_at,
current_timestamp()::timestamp_ntz(3)
);


-- 5. resume customer task

alter task apbb_bank.gold.tsk_dim_customer_scd2 resume;

select * from APBB_BANK.GOLD.DIM_CUSTOMER_SCD2



-- 6. resume root task

alter task APBB_BANK.GOLD.TSK_CBS resume;


-- 7. validate customer dimension

select * from apbb_bank.gold.dim_customer_scd2
order by customer_id, valid_from;

select
    customer_id,
    customer_name,
    customer_sk,
    customer_occupation,
    customer_annual_income,
    customer_segment,
    customer_risk_rating,
    customer_kyc_status,
    valid_from,
    valid_to,
    is_active
from apbb_bank.gold.dim_customer_scd2
where is_active ='FALSE'

select
    customer_id,
    customer_name,
    customer_sk,
    customer_occupation,
    customer_annual_income,
    customer_segment,
    customer_risk_rating,
    customer_kyc_status,
    valid_from,
    valid_to,
    is_active
from apbb_bank.gold.dim_customer_scd2
where CUSTOMER_ANNUAL_INCOME

select customer_id, customer_name,
    lag(customer_annual_income) over (
        partition by customer_id order by valid_from
    ) as old_income,
    customer_annual_income as new_income
from apbb_bank.gold.dim_customer_scd2
qualify old_income < 100000
    and new_income > 100000
