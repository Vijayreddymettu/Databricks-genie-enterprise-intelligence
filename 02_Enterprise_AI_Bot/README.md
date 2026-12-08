

# Enterprise Financial AI Assistant

![Databricks](https://img.shields.io/badge/Databricks-Genie%20REST%20API-FF3621) ![app](https://img.shields.io/badge/app-Streamlit-FF4B4B) ![language](https://img.shields.io/badge/language-Python-3776AB) ![release](https://img.shields.io/badge/release-v1.0-2ea44f)

## 1. Project Overview

A working enterprise AI chatbot integrating Databricks Genie, Unity Gateway, Python and Streamlit.

This is Use Case 2 of the Databricks Genie Enterprise Intelligence project. It extends the Financial Reconciliation Genie developed in Use Case 1 into a standalone conversational application.

## 2. Business Use Case

Enable business users to query governed financial reconciliation data using natural language without writing SQL, while also supporting general insurance and technical knowledge questions.

## 3. Architecture

```text
Business User
      |
Streamlit Chatbot (app.py)
      |
Enterprise AI Agent (agent.py)
      |
Databricks Unity Gateway
GPT OSS 20B Foundation Model
      |
Intelligent Tool Selection
      |
      +-- General Knowledge
      |       |
      |   Direct LLM Response
      |
      +-- Enterprise Financial Data
              |
          Python Genie Client
              |
          Databricks Genie REST API
              |
          SQL Warehouse
              |
          Unity Catalog / Gold Views
              |
          Structured Query Results
              |
          AI Response + Actual Data + SQL
```

## 4. Key Features

- Natural-language financial analysis.
- Dynamic LLM-based tool selection.
- Databricks Genie REST API integration.
- Multi-turn conversational context.
- General knowledge responses.
- Structured financial query results.
- Generated SQL transparency.
- Execution metadata and suggested follow-up questions.
- Conversation reset.
- Environment configuration validation.
- Session information and conversation tracking.

## Engineering decisions worth explaining

- **One tool, chosen by the model.** Company numbers go to Genie; general questions are answered directly.
- **Show the proof.** Actual rows and generated SQL appear beside the model's wording.
- **Guard the prompt.** The model is told never to invent figures and to treat tool results as data, not instructions.
- **Fail clearly.** Failed, cancelled and timed-out Genie requests raise errors instead of returning a guess.

## 5. Technology Stack

- Databricks Free Edition
- Databricks Genie
- Unity Gateway
- GPT OSS 20B
- Unity Catalog
- Python 3.14.2
- Streamlit
- OpenAI Python SDK
- Requests
- Pandas

## 6. Project Structure

```text
02_Enterprise_AI_Bot/
    app.py
    agent.py
    genie_client.py
    test_genie_client.py
    test_multi_turn.py
    test_llm_connection.py
    test_tool_selection.py
    test_enterprise_agent.py
    test_agent_multi_turn.py
    requirements.txt
    .gitignore
    README.md
```

## 7. Prerequisites

- Python installed locally.
- Databricks workspace with an accessible Genie space.
- Financial reconciliation views configured as described in Use Case 1.
- Access to the GPT OSS 20B model through Unity Gateway.
- Databricks access token with the required Genie and AI Gateway permissions.
- Workspace organization ID matching the Unity Gateway client configuration in agent.py.

## 8. Installation

Run the following commands in PowerShell from the repository root.

```powershell
Set-Location 02_Enterprise_AI_Bot

python -m venv .venv

.\.venv\Scripts\Activate.ps1

python -m pip install -r requirements.txt

python -m pip check
```

## 9. Environment Configuration

Configure the following environment variables using your own Databricks workspace details.

```powershell
$env:DATABRICKS_HOST = "https://your-workspace.cloud.databricks.com"

$env:GENIE_SPACE_ID = "your-genie-space-id"

$token = Read-Host "Enter Databricks token" -AsSecureString

$env:DATABRICKS_TOKEN = [System.Net.NetworkCredential]::new("", $token).Password
```

Update the workspace organization ID in agent.py to match your Unity Gateway configuration. The existing implementation uses the original development workspace ID.

The test scripts may also contain development workspace or conversation identifiers that must be updated when running against another workspace.

Never store access tokens in source code or commit them to GitHub.

## 10. Start the Application

```powershell
python -m streamlit run app.py --server.address 127.0.0.1 --server.port 8501
```

Open http://127.0.0.1:8501 in a browser.

The application runs locally and requires connectivity to Databricks services.

## 11. Example Questions

- What is our overall Source-to-Gold financial reconciliation status?
- What is our total Source-to-Gold GWP?
- Break that down by source system.
- Show the GWP by line of business.
- Do we have any Source-to-Gold financial discrepancies?
- What does GWP mean in insurance?
- What is Medallion architecture?

## 12. Verified Financial Results

The following results were validated using the synthetic insurance dataset developed in Use Case 1.

| Metric                |                 Result |
| --------------------- | ---------------------: |
| Batch                 | FIN_BATCH_20260630_001 |
| Currency              |                    USD |
| Source GWP            |         $92,497,348.23 |
| Target GWP            |         $92,497,348.23 |
| Source transactions   |                 10,000 |
| Target transactions   |                 10,000 |
| Financial variance    |                  $0.00 |
| Financial exceptions  |                      0 |
| Reconciliation status |                   PASS |

## 13. Testing Completed

- Genie REST API connectivity.
- Python connector execution.
- Multi-turn Genie conversations.
- Foundation model connectivity.
- Intelligent tool selection.
- End-to-end enterprise agent execution.
- Streamlit chatbot acceptance testing.
- General knowledge response regression testing.
- Financial result accuracy.
- Conversation reset.
- Sidebar refresh.
- Missing-token error handling.
- Python syntax compilation.
- Dependency compatibility.
- Standalone application startup.

## 14. Security

- Credentials supplied through environment variables.
- Local virtual environment excluded from Git.
- Environment files excluded from Git.
- Access tokens must not be committed.
- Local application bound to 127.0.0.1.
- Financial data retrieved through the configured Databricks identity and its permissions.

## 15. What's Next

This is a working proof of concept, not a production deployment.

Future enhancements include:

- OAuth and service principal authentication.
- Per-user identity and authorization.
- Advanced retry and API failure recovery.
- Complete multi-chunk result retrieval.
- Automated regression testing.
- Structured logging and observability.
- Stronger LLM response validation.
- Externalized workspace-specific configuration.
- Production deployment and scalability.

LLM-generated narratives may contain inaccuracies. Actual Genie query results and generated SQL are displayed separately for verification.

## 16. Project Status

Version 1.0 — Working standalone proof of concept.

Developed and tested using Databricks Free Edition.

Technical implementation and acceptance testing completed on December 5, 2026.
