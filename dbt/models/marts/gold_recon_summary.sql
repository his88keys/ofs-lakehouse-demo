-- Gold: one-row "screen of truth" — counts + dollars per category, plus DSO.
{{ config(materialized = 'table') }}

with ex as (
    select * from {{ ref('gold_exceptions') }}
),
dso as (
    select round(avg(date_diff('day', t.job_date, i.invoice_date)), 1) as avg_dso_days
    from {{ ref('stg_field_tickets') }} t
    join {{ ref('stg_invoices') }} i using (ticket_id)
)
select
    count(*)        filter (where category = 'unbilled_signed_ticket')                       as unbilled_n,
    round(sum(abs(dollars)) filter (where category = 'unbilled_signed_ticket'), 2)           as unbilled_dollars,
    count(*)        filter (where category = 'amount_mismatch')                              as mismatch_n,
    round(sum(abs(dollars)) filter (where category = 'amount_mismatch'), 2)                  as mismatch_dollars,
    count(*)        filter (where category = 'missing_afe_or_unsigned')                      as ap_risk_n,
    round(sum(abs(dollars)) filter (where category = 'missing_afe_or_unsigned'), 2)          as ap_risk_dollars,
    count(*)        filter (where category = 'labor_hours_gap')                              as labor_gap_n,
    round(sum(abs(dollars)) filter (where category = 'labor_hours_gap'), 2)                  as labor_gap_dollars,
    round(sum(abs(dollars)), 2)                                                              as total_exposure,
    (select avg_dso_days from dso)                                                           as avg_dso_days
from ex
