-- Silver-equivalent: conform raw field tickets (types, null-out empty AFE, boolean signed).
with raw as (
    select * from read_csv_auto('{{ var("raw_path") }}/field_tickets.csv', header = true)
)
select
    ticket_id,
    cast(job_date as date)                       as job_date,
    lease_id,
    nullif(trim(afe_code), '')                   as afe_code,
    crew,
    cast(lem_hours as double)                    as lem_hours,
    equipment,
    cast(amount as double)                       as amount,
    lower(cast(signed as varchar)) = 'true'      as signed
from raw
