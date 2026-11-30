import json
import os
import threading
import uuid
from typing import Any, Dict, List


class PendingReplicationStore:
    def __init__(self, node_id: str, data_dir: str = "data"):
        self.node_id = node_id
        self.data_dir = data_dir
        self.file_path = os.path.join(data_dir, f"{node_id}_pending_replications.json")
        self._lock = threading.Lock()

        os.makedirs(data_dir, exist_ok=True)
        self._items = self._load()

    def _load(self) -> List[Dict[str, Any]]:
        if not os.path.exists(self.file_path):
            return []

        try:
            with open(self.file_path, "r", encoding="utf-8") as file:
                data = json.load(file)
        except json.JSONDecodeError:
            return []

        return data if isinstance(data, list) else []

    def _save(self) -> None:
        temp_path = self.file_path + ".tmp"

        with open(temp_path, "w", encoding="utf-8") as file:
            json.dump(self._items, file, indent=4, ensure_ascii=False)

        os.replace(temp_path, self.file_path)

    def add(
        self,
        peer: str,
        operation: str,
        key: str,
        value: str,
        clock: int,
        origin_node_id: str,
    ) -> None:
        with self._lock:
            for item in self._items:
                if (
                    item["peer"] == peer
                    and item["operation"] == operation
                    and item["key"] == key
                    and item["clock"] == clock
                    and item["origin_node_id"] == origin_node_id
                ):
                    return

            self._items.append(
                {
                    "id": str(uuid.uuid4()),
                    "peer": peer,
                    "operation": operation,
                    "key": key,
                    "value": value,
                    "clock": clock,
                    "origin_node_id": origin_node_id,
                }
            )
            self._save()

    def all(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [item.copy() for item in self._items]

    def remove(self, item_id: str) -> None:
        with self._lock:
            self._items = [item for item in self._items if item["id"] != item_id]
            self._save()

    def count(self) -> int:
        with self._lock:
            return len(self._items)
