

import os
from openai import OpenAI


client = OpenAI(
    api_key=os.environ["DATABRICKS_TOKEN"],
    base_url=(
        os.environ["DATABRICKS_HOST"].rstrip("/")
        + "/ai-gateway/mlflow/v1"
    ),
    default_headers={
        "X-Databricks-Org-Id": "7474650485861641"
    },
    timeout=60.0,
    max_retries=0
)

MODEL = "system.ai.gpt-oss-20b"

# Register Genie as an available tool
tools = [
    {
        "type": "function",
        "function": {
            "name": "query_financial_genie",
            "description": (
                "Retrieve actual company financial data "
                "from the governed Databricks lakehouse. "
                "Use for company GWP, transaction counts, "
                "financial reconciliation, variances, "
                "exceptions, source systems and "
                "accounting period analysis."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "question": {
                        "type": "string",
                        "description": (
                            "Natural-language financial "
                            "analytics question for Genie."
                        )
                    }
                },
                "required": ["question"],
                "additionalProperties": False
            }
        }
    }
]

system_prompt = (
    "You are an enterprise insurance AI assistant. "
    "Use the financial Genie tool when the user asks "
    "for actual company financial data. "
    "Answer general knowledge questions directly. "
    "Never invent company financial figures."
)

questions = [
    "What is our total Source-to-Gold GWP?",
    "What does GWP mean in insurance?"
]

for question in questions:

    print("\n" + "=" * 60)
    print("QUESTION:", question)

    response = client.chat.completions.create(
        model=MODEL,
        messages=[
            {
                "role": "system",
                "content": system_prompt
            },
            {
                "role": "user",
                "content": question
            }
        ],
        tools=tools,
        tool_choice="auto",
        max_tokens=1024
    )

    message = response.choices[0].message

    if message.tool_calls:

        print("DECISION: INVOKE TOOL")

        for tool_call in message.tool_calls:
            print("Tool:", tool_call.function.name)
            print("Arguments:", tool_call.function.arguments)

    else:

        print("DECISION: DIRECT LLM RESPONSE")
        print("Answer:", message.content)

    print("Token usage:", response.usage)
