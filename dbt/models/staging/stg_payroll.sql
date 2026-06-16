-- Silver-equivalent: conform raw payroll.
select
    payroll_id,
    cast(job_date as date)    as job_date,
    crew,
    cast(hours_paid as double) as hours_paid,
    cast(wage_cost as double)  as wage_cost
from read_csv_auto('{{ var("raw_path") }}/payroll.csv', header = true)
