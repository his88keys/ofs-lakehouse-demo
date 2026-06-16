-- Gold: row-level reconciliation exceptions across tickets / invoices / payroll.
-- One row per problem found, with the dollars at stake. Mirrors src/pipeline.py gold logic.
{{ config(materialized = 'table') }}

with t as (select * from {{ ref('stg_field_tickets') }}),
     i as (select * from {{ ref('stg_invoices') }}),
     p as (select * from {{ ref('stg_payroll') }}),

unbilled as (
    select
        'unbilled_signed_ticket'                  as category,
        t.ticket_id                               as ticket_id,
        t.lease_id || ' · ' || t.equipment        as detail,
        t.amount                                  as dollars
    from t
    left join i on t.ticket_id = i.ticket_id
    where t.signed and i.ticket_id is null
),

mismatch as (
    select
        'amount_mismatch'                                                          as category,
        t.ticket_id                                                                as ticket_id,
        'ticket $' || round(t.amount, 2) || ' vs invoice $' || round(i.amount_billed, 2) as detail,
        round(i.amount_billed - t.amount, 2)                                       as dollars
    from t
    join i on t.ticket_id = i.ticket_id
    where abs(t.amount - i.amount_billed) > 0.01
),

ap_risk as (
    select
        'missing_afe_or_unsigned'                 as category,
        t.ticket_id                               as ticket_id,
        case
            when t.afe_code is null and not t.signed then 'no AFE + unsigned'
            when t.afe_code is null                  then 'no AFE code'
            else 'unsigned'
        end                                       as detail,
        t.amount                                  as dollars
    from t
    where t.afe_code is null or not t.signed
),

paid as (
    select crew, job_date, sum(hours_paid) as hrs_paid
    from p group by crew, job_date
),
billed as (
    select crew, job_date, sum(lem_hours) as hrs_billed
    from t group by crew, job_date
),
labor_gap as (
    select
        'labor_hours_gap'                                                          as category,
        paid.crew || ' ' || paid.job_date                                          as ticket_id,
        round(paid.hrs_paid - coalesce(billed.hrs_billed, 0), 1) || ' hrs paid not billed' as detail,
        round((paid.hrs_paid - coalesce(billed.hrs_billed, 0)) * {{ var('wage_per_hr') }}, 2) as dollars
    from paid
    left join billed using (crew, job_date)
    where paid.hrs_paid - coalesce(billed.hrs_billed, 0) > 0
)

select * from unbilled
union all select * from mismatch
union all select * from ap_risk
union all select * from labor_gap
