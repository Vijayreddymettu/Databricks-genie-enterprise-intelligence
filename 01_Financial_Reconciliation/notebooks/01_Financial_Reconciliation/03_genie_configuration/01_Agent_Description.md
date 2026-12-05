# Financial Reconciliation Genie

Finance analysts, financial controllers, and reconciliation and audit teams can use this agent to compare insurance gross written premium (GWP) and transaction completeness against an independent source snapshot. Data operations teams can use the same views to locate the affected transactions and processing stages.

| Governed Unity Catalog view | Use |
| --- | --- |
| `insurance_genie.gold.vw_financial_reconciliation_summary` | Review status, signed and absolute GWP variances, record and transaction counts, and exceptions by reconciliation path and reporting group. |
| `insurance_genie.gold.vw_financial_reconciliation` | Inspect individual rows by processing stage and trace transactions, policies, accounting periods, and premium changes. |

The lab covers synthetic Guidewire and Legacy PAS premium transactions through Source, Landing, Bronze, Silver, and Gold. It supports the [six configured paths](03_General_Instructions.md) and read-only investigation of variances, missing or unexpected keys, duplicates, and premium differences. The lab uses batch `FIN_BATCH_20260630_001` in USD. Gold-to-general-ledger reconciliation requires an independent ledger dataset. Official reconciliation and sign-off remain with deterministic financial controls. See the [implementation](../notebooks/01_Financial_Reconciliation/02_Reconciliation_Engine/01_Build_Financial_Reconciliation_Views.py) and [lab evidence](../test_results/README.md).
