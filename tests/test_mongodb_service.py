from unittest.mock import MagicMock
from pipeline.services.mongodb_service import MongoDBService


def test_get_work_items_by_priority_order():
    svc = MongoDBService.__new__(MongoDBService)
    svc.pipeline_state = MagicMock()
    svc.pipeline_state.find.side_effect = lambda q, projection=None, **kw: iter([
        {"work_item_id": f"{q['status']}-1", "status": q["status"]}
    ])
    result = svc.get_work_items_by_priority()
    statuses = [r["status"] for r in result]
    assert statuses == ["failed", "in_progress", "todo"]
