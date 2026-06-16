-- Silver-equivalent: conform raw invoices.
select
    invoice_id,
    ticket_id,
    cast(invoice_date as date)      as invoice_date,
    cast(amount_billed as double)   as amount_billed,
    status
from read_csv_auto('{{ var("raw_path") }}/invoices.csv', header = true)
