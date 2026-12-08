# Common questions

These starter questions follow the topics recorded in the lab configuration notes. The numbers correspond to the [curated SQL examples](06_Curated_SQL_Examples.sql).

1. What is the overall Source-to-Gold reconciliation status?
2. How do source and Gold GWP compare by accounting month?
3. Which reconciliation paths have discrepancies?
4. Which source systems and lines of business have Source-to-Gold discrepancies?
5. Which transactions are missing, duplicated, or unexpected between Bronze and Silver?
6. Which transactions have different premium amounts between Source and Gold?

The validation notebook also includes a Legacy PAS Source-to-Gold comparison by state for April through June 2026, with batch and currency preserved.

## Demonstrated $5,000 investigation

The questions below paraphrase the investigation steps. The screenshots capture selected answers.

| Follow-up | Recorded evidence |
| --- | --- |
| What is the current Source-to-Gold status? | FAIL for `FIN_BATCH_20260630_001` in USD. Net and absolute GWP variance were USD 5,000, with one exception and zero transaction count difference. [Detection](../../../screenshots/01_detection.png) |
| Which source system, accounting period, and line of business account for the variance? | Guidewire, May 2026, Commercial Auto. Both sides showed 268 transactions in that group, with one exception. [Drill-down](../../../screenshots/02_drilldown.png) |
| Which transaction and policy are affected? | `TXN-00000001`, `POL-000001`, a Guidewire renewal dated May 29, 2026, in New Jersey. [Transaction](../../../screenshots/03_transaction.png) |
| Where does the premium first diverge? | Gold. The trace shows USD 19,307.72 upstream. Adding the controlled USD 5,000 increment gives an expected Gold amount of USD 24,307.72. The exact Gold amount is clipped in the screenshot. [Stage trace](../../../screenshots/04_stage_trace.png) |

The validation notebook records a deliberate update to the Gold fact. The conversation's suggestion of a transformation defect exceeded what the stage comparison could establish. See the [test record](../../../test_results/README.md).
