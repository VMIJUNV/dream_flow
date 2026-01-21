
class DAG:
    def __init__(self):
        self.predecessors = {}

    def add_node(self, node: str):
        if node not in self.predecessors:
            self.predecessors[node] = []

    def add_node_with_predecessors(self, node, predecessors):
        if node not in self.predecessors:
            self.predecessors[node] = predecessors

    def add_edge(self, u: str, v: str):
        # u -> v
        self.add_node(u)
        self.add_node(v)
        if u not in self.predecessors[v]:
            self.predecessors[v].append(u)

    def find_predecessors(self, node: str):
        return self.predecessors.get(node, [])

    def get_sort_chain(self, node: str):
        if node not in self.predecessors:
            return []

        state = {}
        result = []

        def dfs(node):
            if state.get(node, 0) == 1:
                raise ValueError(f"Cycle detected involving node '{node}'")
            if state.get(node, 0) == 2:
                return
            state[node] = 1
            for dep in self.predecessors.get(node, []):
                dfs(dep)
            state[node] = 2
            result.append(node)

        dfs(node)
        return result

    def topological_sort(self):
        state = {}
        result = []

        def dfs(node):
            if state.get(node, 0) == 1:
                raise ValueError(f"Cycle detected involving node '{node}'")
            if state.get(node, 0) == 2:
                return
            state[node] = 1
            for dep in self.predecessors.get(node, []):
                dfs(dep)
            state[node] = 2
            result.append(node)

        for node in self.predecessors:
            if state.get(node, 0) == 0:
                dfs(node)

        return result
    

if __name__ == "__main__":
    dag = DAG()
    dag.add_node_with_predecessors("e", ["c","d"])
    dag.add_node_with_predecessors("a", ["b"])
    dag.add_node_with_predecessors("b", [])
    dag.add_node_with_predecessors("c", [])
    dag.add_node_with_predecessors("d", ["a","b"])

    print(dag.check())
    print(dag.get_sort_chain("e"))
    print(dag.topological_sort())
