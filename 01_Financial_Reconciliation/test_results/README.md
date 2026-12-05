# Evidence and test results

| Scenario | Result |
|---|---|
| Clean baseline | 10,000 transactions; USD 92,497,348.23 |
| Controlled Gold mismatch | +USD 5,000; one exception; zero count variance |
| Contextual business drill-down | Guidewire / 2026-05 / Commercial Auto; 268 transactions each side |
| Transaction trace | TXN-00000001 / POL-000001; original USD 19,307.72; expected Gold USD 24,307.72 (exact Gold value clipped) |
| Recovery | Version 1 captured; RESTORE command present in export; final validation screenshot shows source total only, zero variance not independently confirmed |

## Actual AI issues vs injected defect
- Earlier ad hoc SQL omitted batch/currency and exception metrics; a curated example improved a subsequent Legacy PAS query. Currency omission recurred in later follow-ups. USD-only data avoids cross-currency mixing in this demo, not in general.
- Genie inferred a Silver-to-Gold transformation error; evidence only localizes the divergence. Actual cause was a deliberate UPDATE to Gold.
- The monthly aggregate is separately stored and was not refreshed by the injected fact-table update.
- Formal benchmarks, GL reconciliation, production permissions testing and multi-currency validation were not completed.

Screenshots are selected actual conversation evidence. The history screenshot containing account identifiers is excluded from the public package. The source export contains the historical mutation and restore commands; use a fresh recovery version for reproduction.
