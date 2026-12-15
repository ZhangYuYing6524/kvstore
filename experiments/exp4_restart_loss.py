from experiments.base import Experiment
from kvstore.node import KVNode

class Exp4RestartLoss(Experiment):
    name = "实验4：节点重启丢内存"
    prediction = "重启后 100 条数据全部丢失，读 k0 返回 None"

    def setup(self, cluster):
        for i in range(100):
            cluster.master_set(f"k{i}", f"v{i}")

    def inject_fault(self, cluster):
        cluster.nodes["node-0"].stop()
        cluster.nodes["node-0"] = KVNode(name="node-0")
        cluster.nodes["node-0"].start()

    def run(self, cluster):
        self.k0_val = cluster.master_get("k0")
        self.size = cluster.nodes["node-0"].size()

    def check(self, cluster) -> bool:
        return self.k0_val is None and self.size == 0

    def conclusion(self, cluster):
        return "数据全部存储在内存中，进程退出即清空，这是缓存场景的设计取舍——题目允许'部分丢失'，换来了极低的读写延迟。"
