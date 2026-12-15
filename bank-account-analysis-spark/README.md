# Bank Accounts Analysis (Dec 2021 vs Dec 2022) — Spark Project

## How to Run
```bash
pip install pyspark pandas
python spark_bank_analysis.py
```

## Key Findings (Validated Component Sums)
- **Data Validation:** In `BRANCH DATA - dec2021.csv`, the raw `CASA` column differs from `CurrentDep + SavingsDep` across all 100 branches, and `AggregateCredit` / `AggregateBusiness` differ across 99 branches. In `BRANCH DATA - dec2022.csv`, all aggregated columns match their component sums. All calculations below use the validated component sums.
- **Top 5 CASA Branches (Dec 2021):** `BRANCH-56` (2,416), `BRANCH-100` (2,411), `BRANCH-34` (2,408), `BRANCH-93` (2,407), `BRANCH-31` (2,406).
- **Top 5 Credit Branches (Dec 2022):** `BRANCH-52` (3,336), `BRANCH-24` (3,310), `BRANCH-91` (3,303), `BRANCH-65` (3,288), `BRANCH-88` (3,284).
- **Credit Totals & YoY % Change (100 Branches):**
  - Retail Credit: `129,246` (2021) -> `130,512` (2022) (**+0.98%**)
  - Agriculture Credit: `90,061` (2021) -> `90,071` (2022) (**+0.01%**)
  - Business Credit: `90,057` (2021) -> `90,042` (2022) (**-0.02%**)
  - Total Credit: `309,364` (2021) -> `310,625` (2022) (**+0.41%**)
- **Deposit-to-Credit Ratio (%):**
  - Overall Bank: **171.82%** in Dec 2021 (`531,552` deposits / `309,364` credit) and **169.43%** in Dec 2022 (`526,290` deposits / `310,625` credit).
