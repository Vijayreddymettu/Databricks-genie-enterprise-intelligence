

import os
import time
import requests


class GenieClient:

    def __init__(self):
        self.host = os.environ["DATABRICKS_HOST"].rstrip("/")
        self.token = os.environ["DATABRICKS_TOKEN"]
        self.space_id = os.environ["GENIE_SPACE_ID"]

        self.base_url = (
            f"{self.host}/api/2.0/genie/spaces/{self.space_id}"
        )

        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json"
        })

    def _request(self, method, endpoint="", payload=None):
        response = self.session.request(
            method=method,
            url=f"{self.base_url}{endpoint}",
            json=payload,
            timeout=30
        )

        response.raise_for_status()
        return response.json()

    def get_space(self):
        return self._request("GET")

    def start_conversation(self, question):
        return self._request(
            "POST",
            "/start-conversation",
            {"content": question}
        )

    def send_message(self, conversation_id, question):
        return self._request(
            "POST",
            f"/conversations/{conversation_id}/messages",
            {"content": question}
        )

    def get_message(self, conversation_id, message_id):
        return self._request(
            "GET",
            f"/conversations/{conversation_id}"
            f"/messages/{message_id}"
        )

    def wait_for_completion(
        self,
        conversation_id,
        message_id,
        timeout=180,
        poll_interval=3
    ):
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            message = self.get_message(
                conversation_id,
                message_id
            )

            status = message.get("status")
            print(f"Genie status: {status}")

            if status == "COMPLETED":
                return message

            if status in {
                "FAILED",
                "CANCELLED",
                "QUERY_RESULT_EXPIRED",
                "FILTERED_FOR_SAFETY"
            }:
                raise RuntimeError(
                    f"Genie request ended with status: {status}"
                )

            time.sleep(poll_interval)

        raise TimeoutError(
            "Genie did not complete within the timeout."
        )

    def get_query_results(
        self,
        conversation_id,
        message_id,
        attachment_id
    ):
        return self._request(
            "GET",
            f"/conversations/{conversation_id}"
            f"/messages/{message_id}"
            f"/attachments/{attachment_id}/query-result"
        )

    def ask(self, question, conversation_id=None):

        if conversation_id:
            response = self.send_message(
                conversation_id,
                question
            )
        else:
            response = self.start_conversation(question)

        conversation_id = (
            response.get("conversation_id")
            or conversation_id
        )

        message_id = (
            response.get("message_id")
            or response.get("id")
            or response.get("message", {}).get("id")
        )

        if not conversation_id or not message_id:
            raise RuntimeError(
                "Missing conversation or message ID."
            )

        message = self.wait_for_completion(
            conversation_id,
            message_id
        )

        output = {
            "conversation_id": conversation_id,
            "message_id": message_id,
            "status": message["status"],
            "answer": "",
            "query_results": [],
            "suggested_questions": []
        }

        for attachment in message.get("attachments", []):

            if "text" in attachment:
                text = attachment["text"].get("content", "")
                output["answer"] += text + "\n"

            if "query" in attachment:
                query = attachment["query"]

                raw_result = self.get_query_results(
                    conversation_id,
                    message_id,
                    attachment["attachment_id"]
                )

                statement = raw_result["statement_response"]

                if statement["status"]["state"] != "SUCCEEDED":
                    raise RuntimeError(
                        "SQL statement did not succeed."
                    )

                manifest = statement.get("manifest", {})
                result = statement.get("result", {})

                columns = [
                    column["name"]
                    for column in manifest.get(
                        "schema", {}
                    ).get("columns", [])
                ]

                rows = result.get("data_array", [])

                output["query_results"].append({
                    "sql": query.get("query", ""),
                    "columns": columns,
                    "rows": rows,
                    "row_count": len(rows),
                    "total_row_count": manifest.get(
                        "total_row_count"
                    ),
                    "truncated": manifest.get(
                        "truncated", False
                    ),
                    "total_chunk_count": manifest.get(
                        "total_chunk_count", 1
                    )
                })

            if "suggested_questions" in attachment:
                output["suggested_questions"].extend(
                    attachment["suggested_questions"].get(
                        "questions", []
                    )
                )

        output["answer"] = output["answer"].strip()

        return output
