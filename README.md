# Tax Form Generation Pipeline — Python Coding Challenge

A realistic, interview-style **Python data-pipeline** exercise: turn dirty
brokerage transactions into per-account tax forms (**XML**), a columnar
**Parquet** summary and a one-page **PDF** — designed to scale to **100M+ rows**.

> Full problem statement in [`PROBLEM.md`](PROBLEM.md). A complete, tested
> reference solution is in [`solution.py`](solution.py).

## Highlights

- **Streaming**: the CSV is read row-by-row through a generator, so memory is
  O(accounts), not O(transactions) — the key to scaling.
- **Correct money**: `Decimal` everywhere, never `float` (no binary rounding on
  currency).
- **Resilient cleaning**: malformed / invalid rows are logged and skipped, never
  crash the run.
- **Multiple outputs**: per-account XML forms, a Parquet summary (pyarrow) and a
  styled PDF table (reportlab).

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python solution.py
```

Outputs land in `out/`:

```
out/form_ACC-001.xml   ... one per account
out/summary.parquet    columnar summary, one row per account
out/summary.pdf        one-page table
```

## Scaling notes (100M+ rows)

- Replace the CSV source with **partitioned Parquet** read via `pyarrow.dataset`
  and process partitions in parallel (one worker per shard).
- The aggregation is a simple fold, so it maps cleanly onto a
  group-by-key reduce (Spark / DuckDB / a sharded worker pool).
- Writing forms is embarrassingly parallel — fan out per account / per shard.

## Why this exists

A clean, self-contained template for practicing (and demonstrating) the kind of
file-processing + performance reasoning that shows up in backend/data
engineering interviews. MIT-licensed — fork it and practice.
