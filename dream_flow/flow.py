from pathlib import Path
from typing import Literal,Any,Optional
from tqdm import tqdm
from threading import Lock
import logging
from logging.handlers import RotatingFileHandler

from .node import Node,FlowNode
from .dag import DAG
from .utils import executor
lock = Lock()

logger = logging.getLogger("DreamFlow")
logger.setLevel(logging.DEBUG)
logger.propagate = False

formatter = logging.Formatter(
    '%(asctime)s [%(levelname)s] [%(filename)s:%(lineno)d] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

class Flow:
    @classmethod
    def from_config(cls, config, node_cls_map: dict[str,type]):
        flow_config = config["flow"]
        nodes_config = config.get("nodes",[])
        edges_config = config.get("edges",[])

        flow = cls(**flow_config)

        for node_config in nodes_config:
            node_kwargs = node_config.copy()
            node_cls_name = node_kwargs.pop("cls")
            node_cls = node_cls_map[node_cls_name]
            node_kwargs["cls"]=node_cls

            flow.add_node(**node_kwargs)
        
        for edge_config in edges_config:
            edge_kwargs = edge_config.copy()
            ports = edge_kwargs.pop("ports",None)
            if ports is not None:
                ports = [tuple(port) for port in ports]
            edge_kwargs["ports"]=ports
            flow.add_edge(**edge_kwargs)

        return flow

    @classmethod
    def from_yaml(cls, config_path: str, node_cls_map: dict[str,type]):
        import yaml
        with open(config_path, "r") as f:
            config = yaml.safe_load(f)
        return cls.from_config(config, node_cls_map)

    def __init__(self, work_path: str):
        self.work_path = Path(work_path)
        self.work_path.mkdir(parents=True, exist_ok=True)

        self.log_path = self.work_path / "logs"
        self.log_path.mkdir(parents=True, exist_ok=True)
        self.stores_path = self.work_path / "stores"
        self.stores_path.mkdir(parents=True, exist_ok=True)

        self.nodes: dict[str,Node] = {}
        self.edges: dict[tuple[str,str],tuple[list,list]] = {}
        self.dag = DAG()
        self.add_flow_node()

        self.init_logger()

    def add_flow_node(self):
        flow_node = FlowNode()
        self.nodes["flow"] = flow_node
        self.dag.add_node("flow")

    def init_logger(self):
        self.log_path.mkdir(parents=True, exist_ok=True)
        log_path = self.log_path / "app.log"
        file_handler = RotatingFileHandler(log_path, maxBytes=1*1024*1024, backupCount=3, encoding='utf-8')
        file_handler.setFormatter(formatter)
        file_handler.setLevel(logging.DEBUG)
        logger.addHandler(file_handler)

        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        console_handler.setLevel(logging.INFO)
        logger.addHandler(console_handler)

    def add_node(self,                
                name: str,
                cls: type,
                run_attr: str = "run",
                params: Optional[dict[str, Any]] = None,
                input_keys: list[str] = [],
                output_keys: list[str] = [],
                version: int = 0,
                store_type: str = "cache",
                ):
        
        node = Node(name=name,
                    cls=cls,
                    run_attr=run_attr,
                    params=params,
                    input_keys=input_keys,
                    output_keys=output_keys,
                    version=version,
                    store_type=store_type,
                    store_path=self.stores_path)
        self.nodes[name] = node
        self.dag.add_node(name)
    
    def add_edge(self, src_name: str, dst_name: str, ports: list[tuple[str,str]]):
        if src_name not in self.nodes:
            raise ValueError(f"src_node {src_name} not found")
        if dst_name not in self.nodes:
            raise ValueError(f"dst_node {dst_name} not found")
        if len(ports) == 0:
            raise ValueError(f"ports must be provided")
        for port in ports:
            if port[0] not in self.nodes[src_name].output_keys:
                raise ValueError(f"src_node {src_name} output_key {port[0]} not found")
            if port[1] not in self.nodes[dst_name].input_keys:
                raise ValueError(f"dst_node {dst_name} input_key {port[1]} not found")
        
        self.edges[(src_name,dst_name)] = ports
        self.dag.add_edge(src_name,dst_name)

    def find_predecessors_outputs(self, name: str, task: int | str):
        predecessors_outputs = {}
        predecessors = self.dag.find_predecessors(name)
        for predecessor in predecessors:
            predecessor_node = self.nodes[predecessor]
            predecessor_output = predecessor_node.find_output(task)
            if predecessor_output is None:
                continue
            edge = self.edges[(predecessor,name)]
            predecessor_output = {port[1]: predecessor_output[port[0]] for port in edge}
            predecessors_outputs.update(predecessor_output)
        return predecessors_outputs

    def run_task_chain(self, task: int | str, chain: list[str]):
        for name in chain:
            node = self.nodes[name]
            if not node.is_task_completed(task):
                predecessors_outputs = self.find_predecessors_outputs(name,task)
                node.run(task,predecessors_outputs)
            self.pbar.set_postfix({"node":name,"task":task})
            self.pbar.update(1)

    def run(self,
            tasks: int | list[int | str],
            node_name: str = None,
            mode: Literal["task","stage"] = "stage",
            num_workers: int = 1
            ):
        
        if isinstance(tasks,int):
            tasks = list(range(tasks))

        if node_name is None:
            chain = self.dag.topological_sort()
        else:
            chain = self.dag.get_sort_chain(node_name)
        chain = [c for c in chain if c != "flow"]

        num_task = len(tasks)
        num_node = len(chain)
        total_task = num_task * num_node
        logger.info(f"chain:{chain}")
        logger.info(f"mode:{mode} num_node:{num_node} num_task:{num_task} num_workers:{num_workers}")
        logger.info(f"Start running")

        self.pbar = tqdm(total = total_task,desc="Running")
        if mode == "task":
            for name in chain:
                self.nodes[name].load()
            kwargs_list = [{"task":task,"chain":chain} for task in tasks]
            executor(self.run_task_chain,kwargs_list,num_workers)
            for name in chain:
                self.nodes[name].unload()
        elif mode == "stage":
            for name in chain:
                self.nodes[name].load()
                kwargs_list = [{"task":task,"chain":[name]} for task in tasks]
                executor(self.run_task_chain,kwargs_list,num_workers)
                self.nodes[name].unload()
        else:
            raise ValueError(f"mode {mode} not supported")
        self.pbar.set_description("done")
        self.pbar.close()
        logger.info(f"Finish running")
