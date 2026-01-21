from typing import Any, Optional
from pathlib import Path
from threading import Lock

from .database.jsonl_db import JsonlDB
from .database.sqlite_db import SqliteDB

lock = Lock()

class Store:
    def __init__(self,
                name: str,
                store_type: str = "cache",
                store_path: Optional[str | Path] = None
                ):
        self.name = name
        self.store_type = store_type
        self.store_path = store_path

        self.cache = {}
        self.db = None

        if self.store_type != "cache" and self.store_path is not None:
            self.load_database()

    def load_database(self):
        if self.store_type == "jsonldb":
            self.db = JsonlDB(self.store_path,self.name)
        elif self.store_type == "sqlitedb":
            self.db = SqliteDB(self.store_path,self.name)
        else:
            raise ValueError(f"Unsupported store type: {self.store_type}")
        
        data = self.db.get_all()
        self.cache = dict(data)

    def get_all_keys(self) -> list[int | str]:
        return list(self.cache.keys())

    def exists(self, key: int | str) -> bool:
        return key in self.cache

    def get(self, key: int | str) -> Any:
        if key not in self.cache:
            raise KeyError(f"Key {key} not found in store {self.name}")
        return self.cache[key]

    def set(self,key: int | str,value: Any):
        with lock:
            if self.db is not None:
                self.db.set(key,value)
            self.cache[key] = value
