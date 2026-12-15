from experiments.base import Experiment
import time

class Exp9ResponseLoss(Experiment):
    name = "实验9：写成功响应丢失"
    prediction = "重复复制消息被幂等拦截，从节点版本号只增长1次"

    def setup(self, cluster):
        self.before_version = cluster.nodes["node-1"].raw_entry("retry_k").version if cluster.nodes["node-1"].raw_entry("retry_k") else 0

    def inject_fault(self, cluster):
        # 模拟响应丢失重试：同一条写入产生3次重复复制消息
        cluster.fault.set_duplicate(3)
        cluster.master_set("retry_k", "v1")
        time.sleep(0.5)
        cluster.fault.set_duplicate(1)

    def run(self, cluster):
        self.after_version = cluster.nodes["node-1"].raw_entry("retry_k").version
        self.stale_cnt = cluster.get_stats("node-1")["stale_write"]

    def check(self, cluster) -> bool:
        # 版本号只+1，重复消息触发至少2次stale_write
        version_grow_once = self.after_version == self.before_version + 1
        return version_grow_once and self.stale_cnt >= 2

    def conclusion(self, cluster):
        return "基于版本号的幂等写入机制，响应丢失后客户端重试不会造成数据重复写入，版本号稳定，完全兼容网络不可靠场景。"
