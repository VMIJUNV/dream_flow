from typing import Optional,Any,Literal
from pathlib import Path
import time
from datetime import datetime

from .store import Store

class Node:
    def __init__(self,
                name: str,
                cls: type,
                run_attr: str = "run",
                params: Optional[dict[str, Any]] = None,
                input_keys: list[str] = [],
                output_keys: list[str] = [],  
                version: int = 0,
                store_type: str = "cache",
                store_path: Optional[str | Path] = None,
                ):
        self.name = name
        self.cls = cls
        self.run_attr = run_attr
        self.params = params if params is not None else {}
        self.input_keys = input_keys
        self.output_keys = output_keys
        self.version = version

        self.store = Store(self.name,store_type,store_path)
        self._is_loaded = False

    def load(self):
        if self._is_loaded:
            return
        
        self.instance = self.cls(**self.params)
        self.run_fn = getattr(self.instance, self.run_attr, None)
        if not callable(self.run_fn):
            raise AttributeError(f"Node '{self.name}' (class {self.cls.__name__}) lacks callable '{self.run_attr}'")
        
        self._is_loaded = True

    def run(self, task: int | str, predecessors_outputs: dict[str,Any]):
        inputs = {k: v for k, v in predecessors_outputs.items() if k in self.input_keys}

        start_time = time.time()
        outputs: dict = self.run_fn(**inputs)
        cost_time = time.time() - start_time
        outputs = {k: v for k, v in outputs.items() if k in self.output_keys}

        temp={
            "meta":{
                "name":self.name,
                "version":self.version,
                "date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "cost_time":cost_time
            },
            "inputs":inputs,
            "outputs":outputs
        }
        self.store.set(task,temp)

    def unload(self):
        self.instance = None
        self.run_fn = None
        
        self._is_loaded = False

    def find_output(self,task: int | str) -> dict[str,Any]:
        return self.store.get(task)["outputs"]

    def export_output(self) -> dict[str,Any]:
        outputs = {}
        for task in self.find_completed_tasks():
            outputs[task] = self.find_output(task)
        return outputs

    def find_completed_tasks(self) -> list[int | str]:
        return self.store.get_all_keys()

    def is_task_completed(self,task: int | str) -> bool:
        is_exist = self.store.exists(task)
        if not is_exist:
            return False
        
        version = self.store.get(task)["meta"]["version"]
        if self.version >= 0 and version == self.version:
            return True
        
        return False


class FlowNode(Node):
    def __init__(self):
        self.name = "flow"
        self.input_keys = []
        self.output_keys = ["task"]
    
    def find_output(self,task: int | str) -> dict[str,Any]:
        return {"task": task}
