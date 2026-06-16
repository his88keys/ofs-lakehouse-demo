"""Generate synthetic-but-realistic oilfield-services operational data.

Three messy sources, the way a real shop exports them — plus intentional anomalies
so the gold reconciliation surfaces actual dollars:
  * field_tickets.csv  — what crews did in the field
  * invoices.csv       — what got billed to the operator
  * payroll.csv        — what crews got paid

Anomalies injected on purpose:
  - signed tickets with NO matching invoice        -> unbilled revenue
  - invoices whose amount != the ticket amount     -> billing errors
  - tickets missing AFE code or signature          -> will bounce from operator AP
  - payroll hours that exceed billed ticket hours  -> labor not recovered
  - varied invoice lag                             -> DSO aging

Deterministic (seeded) so runs are reproducible.
"""
import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)

RAW = Path(__file__).resolve().parent / "raw"
RAW.mkdir(parents=True, exist_ok=True)

CREWS = ["CREW-A", "CREW-B", "CREW-C", "CREW-D"]
LEASES = ["LSD-04-12-082-06W5", "LSD-10-22-079-08W6", "LSD-16-03-084-05W5",
          "LSD-02-19-077-09W6", "LSD-08-31-081-07W5"]
AFE_CODES = ["AFE-2026-1187", "AFE-2026-1204", "AFE-2026-1255", "AFE-2026-1298"]
EQUIPMENT = ["Vac Truck", "Hot Oiler", "Pressure Truck", "Combo Unit", "Steamer"]
WAGE_PER_HR = 78.0

START = date(2026, 4, 1)
N_TICKETS = 60

tickets = []
invoices = []
payroll = []

inv_seq = 5000
pay_seq = 9000

for i in range(1, N_TICKETS + 1):
    tid = f"FT-{1000 + i}"
    job_date = START + timedelta(days=random.randint(0, 45))
    crew = random.choice(CREWS)
    lease = random.choice(LEASES)
    lem_hours = round(random.uniform(3.0, 12.0), 1)
    equipment = random.choice(EQUIPMENT)
    rate = random.choice([165.0, 185.0, 210.0, 240.0])  # $/hr billed
    amount = round(lem_hours * rate, 2)

    # ── anomaly: ~15% missing AFE, ~10% unsigned ──────────────────────────────
    afe = random.choice(AFE_CODES)
    if random.random() < 0.15:
        afe = ""                       # missing AFE -> AP rejection risk
    signed = "true"
    if random.random() < 0.10:
        signed = "false"               # unsigned -> AP rejection risk

    tickets.append([tid, job_date.isoformat(), lease, afe, crew, lem_hours, equipment, f"{amount:.2f}", signed])

    # ── invoicing: most tickets billed, some not; some billed wrong ───────────
    billed = True
    if signed == "true" and random.random() < 0.12:
        billed = False                 # signed but never invoiced -> UNBILLED revenue
    if signed == "false":
        billed = random.random() < 0.5 # unsigned often not billed

    if billed:
        inv_seq += 1
        lag = random.randint(2, 40)    # DSO driver
        inv_date = job_date + timedelta(days=lag)
        amount_billed = amount
        if random.random() < 0.10:     # billing error: wrong amount
            amount_billed = round(amount * random.choice([0.85, 0.9, 1.1, 1.2]), 2)
        status = random.choices(["paid", "outstanding", "disputed"], weights=[6, 3, 1])[0]
        invoices.append([f"INV-{inv_seq}", tid, inv_date.isoformat(), f"{amount_billed:.2f}", status])

    # ── payroll: paid hours sometimes exceed billed LEM hours ─────────────────
    pay_seq += 1
    hours_paid = lem_hours
    if random.random() < 0.30:
        hours_paid = round(lem_hours + random.uniform(0.5, 3.0), 1)  # travel/standby not billed
    payroll.append([f"PR-{pay_seq}", job_date.isoformat(), crew, hours_paid, f"{hours_paid * WAGE_PER_HR:.2f}"])


def write(name, header, rows):
    path = RAW / name
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print(f"  wrote {path}  ({len(rows)} rows)")


print("Generating synthetic OFS data ->", RAW)
write("field_tickets.csv",
      ["ticket_id", "job_date", "lease_id", "afe_code", "crew", "lem_hours", "equipment", "amount", "signed"],
      tickets)
write("invoices.csv",
      ["invoice_id", "ticket_id", "invoice_date", "amount_billed", "status"],
      invoices)
write("payroll.csv",
      ["payroll_id", "job_date", "crew", "hours_paid", "wage_cost"],
      payroll)
print("Done.")
