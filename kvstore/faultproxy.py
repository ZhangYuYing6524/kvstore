import time
import random
from kvstore.messagebus import MessageBus


class FaultProxy:
    def __init__(self, bus: MessageBus):
        self.bus = bus
        # 故障开关，默认全关闭
        self.global_delay = 0       # 全局消息延迟秒数
        self.drop_rate = 0.0        # 丢包率 0~1
        self.dup_count = 1          # 消息重复次数，1=不重复
        self.partition_pairs = set()# 双向分区的节点对
        self.dead_nodes = set()     # 已宕机的节点
        self.clock_skew = {}        # 节点时钟偏移

    # ========== 6个故障原语：外部调用开关 ==========
    def set_delay(self, seconds: float) -> None:
        """设置全局消息延迟"""
        self.global_delay = seconds

    def set_drop_rate(self, rate: float) -> None:
        """设置丢包率，0=不丢，1=全丢"""
        self.drop_rate = max(0.0, min(1.0, rate))

    def set_duplicate(self, count: int) -> None:
        """设置消息重复次数"""
        self.dup_count = max(1, count)

    def set_partition(self, node_a: str, node_b: str, enable: bool) -> None:
        """开启/关闭双向网络分区"""
        pair1 = (node_a, node_b)
        pair2 = (node_b, node_a)
        if enable:
            self.partition_pairs.add(pair1)
            self.partition_pairs.add(pair2)
        else:
            self.partition_pairs.discard(pair1)
            self.partition_pairs.discard(pair2)

    def kill_node(self, node_name: str) -> None:
        """杀死节点：该节点不再收发消息"""
        self.dead_nodes.add(node_name)

    def recover_node(self, node_name: str) -> None:
        """恢复节点"""
        self.dead_nodes.discard(node_name)

    def set_clock_skew(self, node_name: str, skew_seconds: float) -> None:
        """设置节点时钟偏移（正数=快，负数=慢）"""
        self.clock_skew[node_name] = skew_seconds

    # ========== 核心：消息转发入口，所有故障都在这里生效 ==========
    def send(self, from_node: str, to_node: str, message: dict) -> bool:
        """转发一条消息，返回是否成功送达"""
        # 规则1：宕机节点不能发也不能收
        if from_node in self.dead_nodes or to_node in self.dead_nodes:
            return False

        # 规则2：网络分区，节点间不通
        if (from_node, to_node) in self.partition_pairs:
            return False

        # 规则3：随机丢包
        if random.random() < self.drop_rate:
            return False

        # 规则4：全局延迟
        if self.global_delay > 0:
            time.sleep(self.global_delay)

        # 规则5：重复发送
        for _ in range(self.dup_count):
            self.bus.send_to(to_node, message.copy())

        return True

    def broadcast(self, from_node: str, message: dict) -> None:
        """广播走故障代理，逐个节点判断"""
        for target in self.bus.input_queues:
            if target != from_node:
                self.send(from_node, target, message)
