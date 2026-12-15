from experiments.base import Experiment
from kvstore.node import Entry
import time

class Exp3DelayReorder(Experiment):
    name = "实验3：消息延迟乱序到达"
    prediction = "旧版本消息被丢弃，不覆盖新值，stale_write计数增加"

    def setup(self, cluster):
        cluster.master_set("reorder_k", "init")
        time.sleep(0.3)

    def inject_fault(self, cluster):
        # 手动注入两条乱序复制消息：先发新版本，再发旧版本
        new_entry = Entry(value="v2", version=3)
        old_entry = Entry(value="v1", version=2)
        # 直接向从节点队列投递，模拟网络乱序
        cluster.bus.send_to("node-1", {"type": "replicate", "key": "reorder_k", "entry": new_entry})
        cluster.bus.send_to("node-1", {"type": "replicate", "key": "reorder_k", "entry": old_entry})
        time.sleep(0.3)

    def run(self, cluster):
        self.node1_val = cluster.node_get("node-1", "reorder_k")
        self.stale_cnt = cluster.get_stats("node-1")["stale_write"]

    def check(self, cluster) -> bool:
        val_ok = self.node1_val is not None and self.node1_val.value == "v2"
        return val_ok and self.stale_cnt >= 1

    def conclusion(self, cluster):
        return "基于版本号的幂等写入机制天然抵抗消息乱序；旧版本消息后到达时会被直接丢弃，永远不会出现新值被旧值覆盖的情况。"
