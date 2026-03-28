import os
from pymongo import MongoClient
from pipeline.models.pipeline_state import new_pipeline_state
from pipeline.models.memory import new_memory_entry
from pipeline.models.feed import new_feed_event


class MongoDBService:
    def __init__(self):
        self.client = MongoClient(os.environ["MONGODB_URI"])
        db = self.client[os.environ["MONGODB_DB"]]
        self.pipeline_state = db["pipeline_state"]
        self.memory = db["memory"]
        self.feed = db["feed"]

    # --- pipeline_state ---

    def get_work_items_by_priority(self) -> list[dict]:
        result = []
        for status in ["failed", "in_progress", "todo"]:
            result.extend(list(self.pipeline_state.find({"status": status}, {"_id": 0})))
        return result

    def upsert_pipeline_state(self, state: dict) -> None:
        self.pipeline_state.update_one(
            {"work_item_id": state["work_item_id"]},
            {"$set": state},
            upsert=True,
        )

    def get_state(self, work_item_id: str) -> dict | None:
        return self.pipeline_state.find_one({"work_item_id": work_item_id}, {"_id": 0})

    def ensure_state_exists(self, work_item_id: str) -> dict:
        state = self.get_state(work_item_id)
        if not state:
            state = new_pipeline_state(work_item_id)
            self.upsert_pipeline_state(state)
        return state

    # --- memory ---

    def get_recent_memory(self, limit: int = 10) -> list[dict]:
        return list(
            self.memory.find({}, {"_id": 0})
            .sort("created_at", -1)
            .limit(limit)
        )

    def save_memory(self, entry_type: str, context: str, solution: str) -> None:
        entry = new_memory_entry(entry_type, context, solution)
        self.memory.insert_one(entry)

    # --- feed ---

    def write_feed_event(
        self,
        run_id: str,
        work_item_id: str,
        step: str,
        event: str,
        message: str,
        level: str = "info",
    ) -> None:
        event_doc = new_feed_event(run_id, work_item_id, step, event, message, level)
        self.feed.insert_one(event_doc)
