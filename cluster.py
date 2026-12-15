import threading
import time
import argparse
from kvstore.node import KVNode
from kvstore.messagebus import MessageBus
from kvstore.faultproxy import FaultProxy
from kvstore.replication import Leader, Follower


class KVCluster:
    def __init__(self):
        self.node_names = ["node-0", "node-1", "node-2"]
        self.master_name = "node-0"

        # 1. 初始化消息总线 + 故障代理
        self.bus = MessageBus(self.node_names)
        self.fault = FaultProxy(self.bus)

        # 2. 初始化3个KV节点，默认使用A模块Clock时钟
        self.nodes = {}
        for name in self.node_names:
            self.nodes[name] = KVNode(name=name)
            self.nodes[name].start()

        # 3. 初始化复制组件，参数对齐C模块接口
        self.replicators = {}
        # 主节点Leader：写入后通过故障代理广播复制消息
        self.replicators["node-0"] = Leader(
            node=self.nodes["node-0"],
            outbox_queue=self._get_master_send_bus()
        )
        # 从节点Follower：从自己的输入队列收消息
        for name in ["node-1", "node-2"]:
            self.replicators[name] = Follower(
                self.nodes[name],
                self._get_follower_recv_bus(name)
            )

        # 线程控制
        self.running = False
        self.worker_threads = {}

    def _get_master_send_bus(self):
        """适配主节点发送：消息经过 FaultProxy 再广播，支持故障注入"""
        class SenderAdapter:
            def __init__(self, fault_proxy, master_name):
                self.fault = fault_proxy
                self.master = master_name

            def put(self, msg):
                self.fault.broadcast(self.master, msg)

        return SenderAdapter(self.fault, self.master_name)

    def _get_follower_recv_bus(self, node_name):
        """适配从节点接收：超时返回空字典，避免Follower空指针崩溃"""
        class RecvAdapter:
            def __init__(self, bus, name):
                self.bus = bus
                self.name = name

            def get(self, timeout=0.1):
                msg = self.bus.recv(self.name, timeout=timeout)
                # 超时无消息返回空字典，兼容Follower的msg.get调用
                return msg if msg is not None else {}

        return RecvAdapter(self.bus, node_name)

    # ========== 时钟故障接口：对齐A模块Clock.skew ==========
    def set_node_clock_skew(self, node_name: str, delta: float) -> None:
        """给指定节点注入时钟偏移，delta为负表示时间回拨"""
        self.nodes[node_name].clock.skew(delta)

    def get_node_clock_now(self, node_name: str) -> float:
        """获取指定节点当前时钟值，用于实验断言"""
        return self.nodes[node_name].clock.now()

    def start(self):
        """启动集群所有线程"""
        self.running = True
        for name in self.node_names:
            t = threading.Thread(target=self._node_loop, args=(name,), daemon=True)
            t.start()
            self.worker_threads[name] = t

        # 启动复制器后台线程
        for rep in self.replicators.values():
            if hasattr(rep, "start"):
                rep.start()

        print("✅ 3节点集群已启动：主节点 node-0，从节点 node-1、node-2")

    def stop(self):
        """停止集群，释放所有线程"""
        self.running = False
        # 停止所有复制器
        for rep in self.replicators.values():
            if hasattr(rep, "stop"):
                rep.stop()
        # 停止所有节点的过期线程
        for node in self.nodes.values():
            node.stop()
        for t in self.worker_threads.values():
            t.join(timeout=1)
        print("🛑 集群已停止")

    def _node_loop(self, node_name: str):
        """节点后台循环（复制消息由Follower自己的线程处理）"""
        while self.running:
            time.sleep(0.1)

    # ========== 对外便捷接口 ==========
    def master_set(self, key: str, value, ttl=None):
        """向主节点写数据，自动触发复制"""
        return self.replicators[self.master_name].set(key, value, ttl)

    def master_delete(self, key: str):
        """主节点删除数据，自动触发复制"""
        return self.replicators[self.master_name].delete(key)

    def master_get(self, key: str):
        """从主节点读数据"""
        return self.nodes[self.master_name].get(key)

    def node_get(self, node_name: str, key: str):
        """从指定节点读数据，验证副本同步用"""
        return self.nodes[node_name].get(key)

    def get_stats(self, node_name: str) -> dict:
        """获取节点统计信息，写实验断言用"""
        return self.nodes[node_name].stats.copy()


# ========== 命令行演示模式 ==========
if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--demo", action="store_true", help="运行演示")
    args = parser.parse_args()

    if args.demo:
        cluster = KVCluster()
        cluster.start()
        time.sleep(0.5)

        print("\n📝 主节点写入 k1=hello")
        cluster.master_set("k1", "hello")
        print("⏳ 等待同步")
        time.sleep(0.5)

        master_val = cluster.master_get("k1")
        node1_val = cluster.node_get("node-1", "k1")
        node2_val = cluster.node_get("node-2", "k1")

        print(f"🔍 主节点 k1：{master_val.value if master_val else None}")
        print(f"🔍 从节点 node-1 k1：{node1_val.value if node1_val else None}")
        print(f"🔍 从节点 node-2 k1：{node2_val.value if node2_val else None}")

        cluster.stop()
