# Databricks Genie Enterprise Intelligence

A hands-on portfolio using synthetic insurance data in Databricks Free Edition.

| Use case | What it shows | Status |
|---|---|---|
| [01 Financial Reconciliation Genie](01_Financial_Reconciliation/README.md) | Bronze/Silver/Gold pipeline with Unity Catalog over 10,000 synthetic premium transactions, source-to-Gold reconciliation views, and a Genie space that finds and traces a planted GWP mismatch | Implemented and demonstrated |
| [02 Enterprise Financial AI Bot](02_Enterprise_AI_Bot/README.md) | Streamlit AI bot with a Python agent: the GPT OSS 20B model (through the Databricks AI Gateway) decides whether to answer directly or call the Genie REST API; multi-turn Genie conversations; shows the query results and generated SQL with each answer | Version 1.0, working local proof of concept (tested December 5, 2026) |

## How the two fit together

Use case 1 builds the governed reconciliation views and the Genie space. Use case 2 puts a conversational AI bot in front of that same Genie space, so business users can ask finance questions in plain English and still see the actual data and SQL behind each answer.

No production data or production deployment is claimed. Both use cases run on synthetic data.
