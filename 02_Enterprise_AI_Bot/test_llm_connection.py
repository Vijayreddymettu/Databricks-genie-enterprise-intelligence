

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

question = "What does GWP mean in insurance?"

print("\n=== LLM CONNECTION TEST ===")
print("Model: system.ai.gpt-oss-20b")
print("Question:", question)

response = client.chat.completions.create(
    model="system.ai.gpt-oss-20b",
    messages=[
        {
            "role": "user",
            "content": question
        }
    ],
    max_tokens=1024
)

print("\n=== LLM RESPONSE ===")
print(response.choices[0].message.content)

print("\n=== TOKEN USAGE ===")
print(response.usage)

print("\nLLM connectivity test completed.")
