# Coding Exercise — Tax Form Generation Pipeline

> A realistic, interview-style Python exercise. Target time: ~40 min.
> Narrate your reasoning out loud; using AI, Google and docs is encouraged.

## Context

You receive raw brokerage transactions from a client. Build a small pipeline
that, **per account**, aggregates the transactions and generates the tax
artifacts a downstream service would submit to the tax authority.

Input: `data/transactions.csv` (a *small sample*; in production the same file
has **hundreds of millions of rows**, so design with that scale in mind).

CSV columns:

```
account_id, client_name, tx_date, tx_type, symbol, amount, tax_withheld
```

- `tx_type` is one of: `DIVIDEND`, `INTEREST`, `SALE`, `FEE`.
- `amount` is positive for income (DIVIDEND/INTEREST/SALE); `FEE` rows are costs.
- The data is **semi-structured and dirty**: expect missing values, blank
  fields, negative numbers, and at least one malformed row.

## Tasks

1. **Load & clean** the transactions — handle the dirty data explicitly;
   don't crash on the bad row (log/skip it and keep going).

2. **Aggregate per account**:
   - `gross_income`   = sum of DIVIDEND + INTEREST + SALE amounts
   - `total_fees`     = sum of FEE amounts
   - `net_income`     = gross_income - total_fees
   - `total_withheld` = sum of `tax_withheld`

3. **Generate one XML form per account** in `out/` named `form_<account_id>.xml`.

4. **Write a summary** `out/summary.parquet` with one row per account.

5. **Bonus:** a one-page `out/summary.pdf` table, and a note on how you'd make
   steps 3–4 scale to 100M+ rows.

## What's being assessed

- Correctness on the dirty data (the malformed row must NOT crash the pipeline).
- Money handling (precision — think before using `float`).
- Performance instinct at scale (memory, streaming, columnar formats).
- How you reason and explain your decisions.
