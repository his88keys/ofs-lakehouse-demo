-- Gold: reconcile tickets <-> invoices <-> payroll on Snowflake.
-- Same business logic as src/pipeline.py and dbt/models/marts, in Snowflake SQL.
use database ofs_lakehouse;
create schema if not exists gold;
use schema gold;

create or replace table gold_exceptions as
with t as (select * from staging.stg_field_tickets),
     i as (select * from staging.stg_invoices),
     p as (select * from staging.stg_payroll),

unbilled as (
    select
        'unbilled_signed_ticket'            as category,
        t.ticket_id                         as ticket_id,
        t.lease_id || ' · ' || t.equipment  as detail,
        t.amount                            as dollars
    from t
    left join i on t.ticket_id = i.ticket_id
    where t.signed and i.ticket_id is null
),
mismatch as (
    select
        'amount_mismatch'                                                                          as category,
        t.ticket_id                                                                                as ticket_id,
        'ticket $' || to_varchar(round(t.amount, 2)) || ' vs invoice $' || to_varchar(round(i.amount_billed, 2)) as detail,
        round(i.amount_billed - t.amount, 2)                                                       as dollars
    from t
    join i on t.ticket_id = i.ticket_id
    where abs(t.amount - i.amount_billed) > 0.01
),
ap_risk as (
    select
        'missing_afe_or_unsigned'           as category,
        t.ticket_id                         as ticket_id,
        case
            when t.afe_code is null and not t.signed then 'no AFE + unsigned'
            when t.afe_code is null                  then 'no AFE code'
            else 'unsigned'
        end                                 as detail,
        t.amount                            as dollars
    from t
    where t.afe_code is null or not t.signed
),
paid as (
    select crew, job_date, sum(hours_paid) as hrs_paid from p group by crew, job_date
),
billed as (
    select crew, job_date, sum(lem_hours) as hrs_billed from t group by crew, job_date
),
labor_gap as (
    select
        'labor_hours_gap'                                                                          as category,
        paid.crew || ' ' || to_varchar(paid.job_date)                                              as ticket_id,
        to_varchar(round(paid.hrs_paid - coalesce(billed.hrs_billed, 0), 1)) || ' hrs paid not billed' as detail,
        round((paid.hrs_paid - coalesce(billed.hrs_billed, 0)) * 78.0, 2)                          as dollars
    from paid
    left join billed on paid.crew = billed.crew and paid.job_date = billed.job_date
    where paid.hrs_paid - coalesce(billed.hrs_billed, 0) > 0
)
select * from unbilled
union all select * from mismatch
union all select * from ap_risk
union all select * from labor_gap;

create or replace table gold_recon_summary as
with ex as (select * from gold_exceptions),
     dso as (
        select round(avg(datediff(day, t.job_date, i.invoice_date)), 1) as avg_dso_days
        from staging.stg_field_tickets t
        join staging.stg_invoices i on t.ticket_id = i.ticket_id
     )
select
    count_if(category = 'unbilled_signed_ticket')                                  as unbilled_n,
    round(sum(iff(category = 'unbilled_signed_ticket', abs(dollars), 0)), 2)        as unbilled_dollars,
    count_if(category = 'amount_mismatch')                                         as mismatch_n,
    round(sum(iff(category = 'amount_mismatch', abs(dollars), 0)), 2)               as mismatch_dollars,
    count_if(category = 'missing_afe_or_unsigned')                                 as ap_risk_n,
    round(sum(iff(category = 'missing_afe_or_unsigned', abs(dollars), 0)), 2)       as ap_risk_dollars,
    count_if(category = 'labor_hours_gap')                                         as labor_gap_n,
    round(sum(iff(category = 'labor_hours_gap', abs(dollars), 0)), 2)               as labor_gap_dollars,
    round(sum(abs(dollars)), 2)                                                    as total_exposure,
    (select avg_dso_days from dso)                                                 as avg_dso_days
from ex;

-- One screen of truth:
select * from gold_recon_summary;
select category, count(*) as n, round(sum(abs(dollars))) as dollars
from gold_exceptions group by category order by dollars desc;
