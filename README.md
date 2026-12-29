# LedgerSync

Can a payment pipeline handle a retry without changing settlement totals? This Databricks project uses PySpark, Spark SQL and Delta Lake to test that question on synthetic transactions.

## Verified run

| Measure | Result |
|---|---:|
| Initial payments | 100,000 |
| Incoming events | 31,000 |
| Final unique keys | 105,000 |
| Refunded payments | 10,000 |
| Net settled amount in cents | 100,702,500 |
| Rows changed after replay | 0 |

## Reproduce

Import [LedgerSync.py](LedgerSync.py) into Databricks as a source notebook. Use a scratch catalog with schema creation rights. Run all cells. The script creates an isolated schema and prints its name. Expect a PASS line and a summary by payment state.

## Data contract

Each payment has an ID, a monotonic revision, a status and integer cents. The batch includes 10,000 refunds, 10,000 corrections, 5,000 new payments, 5,000 stale events and 1,000 duplicates. Exact copies collapse before a window function selects the latest revision per ID. Conflicting source payloads at the same revision fail the batch.

Delta MERGE updates only newer revisions. Two directional EXCEPT ALL checks compare the full table against a saved snapshot after replay. Checking only sums could hide offsetting errors.

## Scope

This AI-assisted demonstration assumes one writer. Production use would need immutable event history, conflict detection against prior batches and reconciliation with an independent ledger. No live payment information is used.
