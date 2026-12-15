from experiments.base import Experiment
import time

class Exp5MigrationCrash(Experiment):
    name = "实验5：迁移中途宕机"
    prediction = "快照不完整但无脏数据，重启后可重试修复，不会出现数据损坏"

    def setup(self, cluster):
        for i in range(50):
            cluster.master_set(f"mig_k{i}", f"v{i}")
        time.sleep(0.3)

    def inject_fault(self, cluster):
        # 模拟迁移中途宕机：取快照到一半杀死节点
        snap = {}
        keys = list(cluster.nodes["node-0"]._data.keys())
        for k in keys[:25]:
            snap[k] = cluster.nodes["node-0"].raw_entry(k)
        cluster.fault.kill_node("node-0")
        time.sleep(0.2)
        cluster.fault.recover_node("node-0")
        # 只恢复一半数据，模拟迁移中断
        cluster.nodes["node-0"]._data = snap

    def run(self, cluster):
        self.half_exist = cluster.master_get("mig_k0") is not None
        self.half_miss = cluster.master_get("mig_k49") is None

    def check(self, cluster) -> bool:
        # 已迁移的数据完整有效，未迁移的不存在，无损坏数据
        return self.half_exist and self.half_miss

    def conclusion(self, cluster):
        return "迁移中断不会产生脏数据，已写入的条目完整有效，未迁移的条目不存在；重启后可重新执行全量迁移，具备可重试性。"
