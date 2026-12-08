# Databricks Genie Enterprise Intelligence

![Databricks](https://img.shields.io/badge/Databricks-Genie-FF3621) ![Unity](https://img.shields.io/badge/Unity-Catalog-1B3139) ![pattern](https://img.shields.io/badge/pattern-Medallion-b5651d) ![app](https://img.shields.io/badge/app-Streamlit-FF4B4B) ![language](https://img.shields.io/badge/language-Python-3776AB)
[![License: All Rights Reserved](https://img.shields.io/badge/License-All%20Rights%20Reserved-red.svg)](LICENSE)

Ask finance questions in plain English and see the data behind every answer. A Databricks
Genie space over reconciliation views finds a premium mismatch and traces it to one
transaction, and a Streamlit AI bot puts a chat screen in front of that same Genie space.
Built in Databricks Free Edition on synthetic insurance data.

![Genie detecting a premium mismatch, drilling down, identifying the transaction and tracing the processing stage](01_Financial_Reconciliation/screenshots/demo.gif)

## Use cases

| Use case | What it shows | Status |
|---|---|---|
| [01 Financial Reconciliation Genie](01_Financial_Reconciliation/README.md) | Bronze/Silver/Gold pipeline with Unity Catalog over 10,000 synthetic premium transactions, source-to-Gold reconciliation views, and a Genie space that finds and traces a planted GWP mismatch | Implemented and demonstrated |
| [02 Enterprise Financial AI Bot](02_Enterprise_AI_Bot/README.md) | Streamlit AI bot with a Python agent: GPT OSS 20B (through the Databricks AI Gateway) decides whether to answer directly or call the Genie REST API; multi-turn conversations; shows query results and generated SQL | Version 1.0, local proof of concept (tested December 5, 2026) |

## Architecture

```text
Synthetic policy systems -> Landing -> Bronze -> Silver -> Gold
                                  |
                                  v
                    Reconciliation views (Unity Catalog)
                         |                    |
                         v                    v
                    Dashboard           Genie space
                                              ^
                                              | Genie REST API
Business user -> Streamlit chat -> Python agent (GPT OSS 20B)
                                              |
                                              +-> general questions answered directly
```

## Engineering decisions worth explaining

- **Reconciliation logic lives in SQL views, not in the model.** Genie reads and explains; the
  views decide what counts as a difference.
- **Evidence is separated from explanation.** Genie once suggested a cause the data did not
  prove, so query results and SQL are treated as the evidence and the narrative as a lead.
- **Important filters need more than instructions.** Genie dropped the currency filter on some
  follow-ups, which points to enforcing such rules in views, trusted queries and benchmarks.

## Scope

A portfolio proof of concept on synthetic data, not a production deployment.

## License

**All Rights Reserved, Copyright (c) 2026 Vijay Mettu.** Public for viewing only. Full terms in [`LICENSE`](LICENSE).
