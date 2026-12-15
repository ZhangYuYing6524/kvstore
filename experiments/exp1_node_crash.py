from experiments.base import Experiment
import time

class Exp1NodeCrash(Experiment):
    name = "实验1：一个副本突然宕机"
    prediction = "主节点写入不受影响，宕机从节点数据停留在旧值，正常从节点同步正常"

    def setup(self, cluster):
        cluster.master_set("old_key", "old_val")
        time.sleep(0.3)

    def inject_fault(self, cluster):
        cluster.fault.kill_node("node-1")

    def run(self, cluster):
        cluster.master_set("crash_key", "after_crash")
        time.sleep(0.3)
        self.master_val = cluster.master_get("crash_key")
        self.dead_val = cluster.node_get("node-1", "crash_key")
        self.alive_val = cluster.node_get("node-2", "crash_key")

    def check(self, cluster) -> bool:
        master_ok = self.master_val is not None and self.master_val.value == "after_crash"
        dead_ok = self.dead_val is None
        alive_ok = self.alive_val is not None and self.alive_val.value == "after_crash"
        return master_ok and dead_ok and alive_ok

    def conclusion(self, cluster):
        return "异步复制下单副本宕机不阻塞主写入，仅数据同步延迟；恢复后可通过复制日志补齐，符合最终一致性保证，是缓存场景的设计取舍。"
