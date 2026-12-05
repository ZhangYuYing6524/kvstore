from experiments.base import Experiment
from kvstore.clock import MonotonicClock, RollbackSafeClock
from kvstore.node import KVNode
import time


class Exp8ClockRollback(Experiment):
    name = "实验8：系统时间倒退一分钟"
    prediction = "裸墙钟：已过期的 key 复活；防倒退时钟：仍返回 None，绝不返回脏数据"

    def setup(self, cluster):
        # 分别用两种时钟创建测试节点
        self.raw_clock = MonotonicClock()
        self.safe_clock = RollbackSafeClock()
        # 写入带TTL的key
        self.raw_node = KVNode(clock=self.raw_clock)
        self.safe_node = KVNode(clock=self.safe_clock)
        self.raw_node.set("test_k", "v1", ttl=1)
        self.safe_node.set("test_k", "v1", ttl=1)
        time.sleep(1.1)  # 等待key过期

    def inject_fault(self, cluster):
        # 注入故障：时钟回拨5秒（等价复现1分钟回拨）
        self.raw_clock.advance(-5)
        self.safe_clock.advance(-5)

    def run(self, cluster):
        self.raw_result = self.raw_node.get("test_k")
        self.safe_result = self.safe_node.get("test_k")

    def check(self, cluster) -> bool:
        # 裸时钟：过期key复活，能读到值
        raw_resurrect = self.raw_result is not None and self.raw_result.value == "v1"
        # 防倒退时钟：仍然返回None
        safe_stable = self.safe_result is None
        return raw_resurrect and safe_stable

    def conclusion(self, cluster):
        return "裸墙钟违反了'不返回过期数据'的不变量；我们用 RollbackSafeClock 钳位已观测最大时间，保证不变量成立。取舍：回拨期间 TTL 暂停（数据多活几秒），但绝不返回脏数据。"
