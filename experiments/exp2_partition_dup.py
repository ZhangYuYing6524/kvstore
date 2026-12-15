from experiments.base import Experiment
import time

class Exp2PartitionDup(Experiment):
    name = "实验2：双向分区+消息重复"
    prediction = "分区阻断副本同步，重复消息被幂等拦截，stale_write计数增加"

    def setup(self, cluster):
        cluster.master_set("part_key", "v1")
        time.sleep(0.3)

    def inject_fault(self, cluster):
        # 验证1：分区阻断通信
        cluster.fault.set_partition("node-0", "node-1", enable=True)
        cluster.master_set("part_key", "v2")
        time.sleep(0.3)
        self.partition_val = cluster.node_get("node-1", "part_key")
        cluster.fault.set_partition("node-0", "node-1", enable=False)

        # 验证2：消息重复的幂等性
        cluster.fault.set_duplicate(3)
        cluster.master_set("part_key", "v3")
        time.sleep(0.5)
        cluster.fault.set_duplicate(1)

    def run(self, cluster):
        self.final_val = cluster.node_get("node-1", "part_key")
        self.stale_cnt = cluster.get_stats("node-1")["stale_write"]

    def check(self, cluster) -> bool:
        # 分区时停留在旧值v1；最终同步到v3；重复消息触发至少2次stale_write
        partition_old = self.partition_val is not None and self.partition_val.value == "v1"
        final_new = self.final_val is not None and self.final_val.value == "v3"
        return partition_old and final_new and self.stale_cnt >= 2

    def conclusion(self, cluster):
        return "网络分区会阻断副本同步，符合最终一致性；重复消息被版本号机制天然拦截，幂等性生效，不会造成数据错乱和版本号异常增长。"
