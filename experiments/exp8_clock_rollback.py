from experiments.base import Experiment
from kvstore.clock import Clock, RollbackSafeClock
from kvstore.node import KVNode
import time

class Exp8ClockRollback(Experiment):
    name = "实验8：系统时间倒退一分钟"
    prediction = "裸墙钟：已过期的 key 复活；防倒退时钟：仍返回 None，绝不返回脏数据"

    def setup(self, cluster):
        self.raw_clock = Clock()
        self.safe_clock = RollbackSafeClock()
        self.raw_node = KVNode(clock=self.raw_clock, sweep_interval=None)
        self.safe_node = KVNode(clock=self.safe_clock, sweep_interval=None)

        self.raw_node.set("test_k", "v1", ttl=0.1)
        self.safe_node.set("test_k", "v1", ttl=0.1)
        time.sleep(0.15)

        # 关键：更新防倒退时钟的最大观测时间，让钳位生效
        self.raw_clock.now()
        self.safe_clock.now()

    def inject_fault(self, cluster):
        self.raw_clock.skew(-10)
        self.safe_clock.skew(-10)

    def run(self, cluster):
        self.raw_result = self.raw_node.get("test_k")
        self.safe_result = self.safe_node.get("test_k")

    def check(self, cluster) -> bool:
        raw_resurrect = self.raw_result is not None and self.raw_result.value == "v1"
        safe_stable = self.safe_result is None
        return raw_resurrect and safe_stable

    def conclusion(self, cluster):
        return "裸墙钟违反了'不返回过期数据'的不变量；RollbackSafeClock钳位已观测最大时间，保证不变量成立。取舍：回拨期间TTL短暂暂停，但绝不返回脏数据。"
