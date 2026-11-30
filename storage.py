import json
import os
import threading
from typing import Optional, Dict, Any


class JsonStorage:
    def __init__(self, node_id: str, data_dir: str = "data"):
        self.node_id = node_id
        self.data_dir = data_dir
        self.file_path = os.path.join(data_dir, f"{node_id}.json")
        self._lock = threading.Lock()

        os.makedirs(data_dir, exist_ok=True)
        self._data = self._load()

    def _load(self) -> Dict[str, Any]:
        if not os.path.exists(self.file_path):
            return {}

        try:
            with open(self.file_path, "r", encoding="utf-8") as file:
                return json.load(file)
        except json.JSONDecodeError:
            return {}

    def _save(self) -> None:
        temp_path = self.file_path + ".tmp"

        with open(temp_path, "w", encoding="utf-8") as file:
            json.dump(self._data, file, indent=4, ensure_ascii=False)

        os.replace(temp_path, self.file_path)

    def _should_update(self, key: str, incoming_clock: int, incoming_node_id: str) -> bool:
        current = self._data.get(key)

        if current is None:
            return True

        current_clock = current.get("clock", 0)
        current_node_id = current.get("node_id", "")

        if incoming_clock > current_clock:
            return True

        if incoming_clock == current_clock and incoming_node_id > current_node_id:
            return True

        return False

    def put(self, key: str, value: str, clock: int, origin_node_id: str) -> bool:
        with self._lock:
            if not self._should_update(key, clock, origin_node_id):
                return False

            self._data[key] = {
                "value": value,
                "clock": clock,
                "node_id": origin_node_id,
                "deleted": False
            }

            self._save()
            return True

    def get(self, key: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            item = self._data.get(key)

            if item is None:
                return None

            if item.get("deleted", False):
                return None

            return item.copy()

    def delete(self, key: str, clock: int, origin_node_id: str) -> bool:
        with self._lock:
            if not self._should_update(key, clock, origin_node_id):
                return False

            self._data[key] = {
                "value": "",
                "clock": clock,
                "node_id": origin_node_id,
                "deleted": True
            }

            self._save()
            return True

    def all_data(self) -> Dict[str, Any]:
        with self._lock:
            return self._data.copy()