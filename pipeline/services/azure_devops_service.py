import os
from azure.devops.connection import Connection
from msrest.authentication import BasicAuthentication


class AzureDevOpsService:
    def __init__(self):
        credentials = BasicAuthentication("", os.environ["AZURE_DEVOPS_PAT"])
        connection = Connection(
            base_url=os.environ["AZURE_DEVOPS_ORG_URL"],
            creds=credentials,
        )
        self.wit_client = connection.clients.get_work_item_tracking_client()
        self.project = os.environ["AZURE_DEVOPS_PROJECT"]

    def get_work_items(self, states: list[str] | None = None) -> list[dict]:
        state_filter = ""
        if states:
            quoted = ", ".join(f'"{s}"' for s in states)
            state_filter = f"AND [System.State] IN ({quoted})"

        wiql = {
            "query": f"""
                SELECT [System.Id], [System.Title], [System.Description], [System.State]
                FROM WorkItems
                WHERE [System.TeamProject] = '{self.project}'
                {state_filter}
                ORDER BY [System.CreatedDate] ASC
            """
        }
        result = self.wit_client.query_by_wiql(wiql)
        if not result.work_items:
            return []

        ids = [wi.id for wi in result.work_items]
        items = self.wit_client.get_work_items(ids=ids, fields=[
            "System.Id",
            "System.Title",
            "System.Description",
            "System.State",
        ])
        return [
            {
                "id": str(item.id),
                "title": item.fields.get("System.Title", ""),
                "description": item.fields.get("System.Description", ""),
                "state": item.fields.get("System.State", ""),
            }
            for item in items
        ]

    def create_work_item(self, title: str, description: str, work_item_type: str = "Task") -> dict:
        from azure.devops.v7_1.work_item_tracking.models import JsonPatchOperation
        patch_document = [
            JsonPatchOperation(op="add", path="/fields/System.Title", value=title),
            JsonPatchOperation(op="add", path="/fields/System.Description", value=description),
        ]
        item = self.wit_client.create_work_item(
            document=patch_document,
            project=self.project,
            type=work_item_type,
        )
        return {"id": str(item.id), "title": title}

    def update_work_item(self, work_item_id: str, state: str, comment: str = "") -> dict:
        from azure.devops.v7_1.work_item_tracking.models import JsonPatchOperation
        patch_document = [
            JsonPatchOperation(op="add", path="/fields/System.State", value=state),
        ]
        if comment:
            patch_document.append(
                JsonPatchOperation(op="add", path="/fields/System.History", value=comment)
            )
        item = self.wit_client.update_work_item(
            document=patch_document,
            id=int(work_item_id),
            project=self.project,
        )
        return {"id": str(item.id), "state": state}
