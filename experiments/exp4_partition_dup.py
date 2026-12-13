from experiments.base import Experiment
from kvstore.node import KVNode
import time


class Exp4RestartLoss(Experiment):
    name = "实验4：节点重启丢内存"
    prediction = "重启后 100 条数据全部丢失，读 k0 返回 None"

    def setup(self, cluster):
        # 主节点写入100条测试数据
        for i in range(100):
            cluster.master_set(f"k{i}", f"v{i}")
        time.sleep(0.3)
        self.before_size = len(cluster.nodes["node-0"].snapshot())

    def inject_fault(self, cluster):
        # 模拟节点重启：销毁旧实例，新建空KVNode
        cluster.nodes["node-0"] = KVNode()

    def run(self, cluster):
        self.after_size = len(cluster.nodes["node-0"].snapshot())
        self.read_k0_result = cluster.nodes["node-0"].get("k0")

    def check(self, cluster) -> bool:
        size_correct = (self.before_size == 100 and self.after_size == 0)
        read_correct = (self.read_k0_result is None)
        return size_correct and read_correct

    def conclusion(self, cluster):
        return "符合预期。数据在内存里，进程退出即清空，这是缓存场景的设计取舍——题目允许'部分丢失'。违反了持久性保证，但这是主动选的：换低延迟。要少丢只能靠异步复制机制。"
