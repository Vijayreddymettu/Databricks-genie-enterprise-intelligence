# Financial Reconciliation Genie

![Databricks](https://img.shields.io/badge/Databricks-Genie-FF3621) ![pattern](https://img.shields.io/badge/pattern-Medallion-b5651d) ![storage](https://img.shields.io/badge/storage-Delta%20Lake-00ADD8)

![Genie finding and tracing a premium mismatch](screenshots/demo.gif)

## Business problem
Finance needs to detect gross written premium (GWP) differences and trace them to the affected policy, transaction and processing stage without manually writing SQL.

## Architecture
```mermaid
flowchart LR
 S[Synthetic Guidewire and Legacy PAS] --> L[Landing files] --> B[Bronze Auto Loader] --> V[Silver validation and Delta MERGE] --> G[Gold fact and monthly aggregate]
 S --> R[Reconciliation views]
 L --> R
 B --> R
 V --> R
 G --> R
 R --> D[Finance dashboard]
 R --> A[Financial Reconciliation Genie]
```

## Reproduce the lab
Use an isolated Databricks Free Edition workspace with Unity Catalog, notebook compute and a SQL warehouse. Import the source notebooks preserving their directories. Run in this order, inspecting each cell and its prerequisites:

1. `00_Common/01_Environment_Setup/01_Initialize_Environment.py`
2. `00_Common/02_Source_Data_Generation/01_Generate_Premium_Transactions.py`
3. `00_Common/02_Source_Data_Generation/02_Load_Landing_Files..py`
4. `00_Common/03_Bronze/01_Ingest_Premium_Transactions.py`
5. `00_Common/04_Silver/01_Process_Premium_Transactions.py`
6. `01_Financial_Reconciliation/01_Gold_Data_Products/01_Build_Financial_Data_Products.py`
7. `01_Financial_Reconciliation/02_Reconciliation_Engine/01_Build_Financial_Reconciliation_Views.py`
8. `01_Financial_Reconciliation/04_Testing_and_Validation/VAL_03_Legacy_PAS_Q2_State_Reconciliation.py` — run selectively, not Run All. Contains a deliberate mutation and historical RESTORE. Capture your own recovery version before any mutation.

Paths above are relative to `notebooks/`. Original exported source is preserved, including exploratory cells and historical notes. It has not been rerun as a clean installation. Review overwrite operations, checkpoints, and recovery commands before execution. Never run against production.

## Results
Baseline: 10,000 synthetic transactions, USD 92,497,348.23 GWP. A controlled +USD 5,000 Gold premium mismatch was detected by Genie with one financial exception and zero transaction count difference. Follow-up questions identified Guidewire, May 2026, Commercial Auto, transaction TXN-00000001 and policy POL-000001. The first divergent stage was Gold.

![Detection](screenshots/01_detection.png)
![Business drill-down](screenshots/02_drilldown.png)
![Transaction identification](screenshots/03_transaction.png)
![Stage trace](screenshots/04_stage_trace.png)

## Engineering decisions worth explaining

- **Compare at a common grain.** Each stage is aggregated before joining, so duplicate rows cannot multiply totals.
- **Signed premiums.** Cancellations stay negative, and net and absolute variance are reported separately.
- **Batch and currency isolation.** Totals from different batches or currencies are never added together.
- **Check the AI.** Generated SQL is reviewed, and a suggested cause is treated as a hypothesis until proven.

## What's next

- Formal Genie benchmarks and complete automated coverage
- Multi-currency validation and Gold-to-General-Ledger reconciliation
- Production permission testing
- A clean rerun of the exported notebooks and a captured end-to-end recovery check
- Native Genie and dashboard exports

## Supporting material
- [Genie configuration](notebooks/01_Financial_Reconciliation/03_genie_configuration/README.md)
- [Dashboard design](dashboard/README.md)
- [Test results and limitations](test_results/README.md)

This is a lab on synthetic data, not a production deployment.
