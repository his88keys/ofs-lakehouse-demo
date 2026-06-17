-- Silver-equivalent: conformed views over the raw bronze tables.
use database ofs_lakehouse;
create schema if not exists staging;
use schema staging;

create or replace view stg_field_tickets as
select
    ticket_id,
    to_date(job_date)              as job_date,
    lease_id,
    nullif(trim(afe_code), '')     as afe_code,
    crew,
    amount::float                  as amount,
    lem_hours::float               as lem_hours,
    equipment,
    (lower(signed) = 'true')       as signed
from raw.field_tickets;

create or replace view stg_invoices as
select
    invoice_id,
    ticket_id,
    to_date(invoice_date)          as invoice_date,
    amount_billed::float           as amount_billed,
    status
from raw.invoices;

create or replace view stg_payroll as
select
    payroll_id,
    to_date(job_date)              as job_date,
    crew,
    hours_paid::float              as hours_paid,
    wage_cost::float               as wage_cost
from raw.payroll;
