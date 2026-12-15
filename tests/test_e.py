import sys
import os
# 将当前脚本所在目录的上一级目录（即 kvstore 的根目录）加入到系统路径中
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
import time
from kvstore.messagebus import MessageBus
from kvstore.faultproxy import FaultProxy


def test_delay():
    """测试消息延迟生效"""
    bus = MessageBus(["n0", "n1"])
    proxy = FaultProxy(bus)
    proxy.set_delay(0.5)
    start = time.time()
    proxy.send("n0", "n1", {"test": 1})
    cost = time.time() - start
    assert cost >= 0.45, f"延迟没生效，耗时{cost}"
    assert bus.recv("n1") is not None
    print("✅ 延迟测试通过")


def test_drop():
    """测试丢包生效"""
    bus = MessageBus(["n0", "n1"])
    proxy = FaultProxy(bus)
    proxy.set_drop_rate(1.0)  # 全丢
    success = proxy.send("n0", "n1", {"test": 1})
    assert not success
    assert bus.recv("n1", timeout=0.2) is None
    print("✅ 丢包测试通过")


def test_kill_node():
    """测试节点宕机/恢复生效"""
    bus = MessageBus(["n0", "n1"])
    proxy = FaultProxy(bus)
    proxy.kill_node("n1")
    proxy.send("n0", "n1", {"test": 1})
    assert bus.recv("n1", timeout=0.2) is None
    proxy.recover_node("n1")
    proxy.send("n0", "n1", {"test": 2})
    assert bus.recv("n1") is not None
    print("✅ 节点宕机/恢复测试通过")


def test_partition():
    """测试网络分区生效"""
    bus = MessageBus(["n0", "n1"])
    proxy = FaultProxy(bus)
    proxy.set_partition("n0", "n1", enable=True)
    success = proxy.send("n0", "n1", {"test": 1})
    assert not success
    assert bus.recv("n1", timeout=0.2) is None
    proxy.set_partition("n0", "n1", enable=False)
    proxy.send("n0", "n1", {"test": 2})
    assert bus.recv("n1") is not None
    print("✅ 网络分区测试通过")


def test_duplicate():
    """测试消息重复发送生效"""
    bus = MessageBus(["n0", "n1"])
    proxy = FaultProxy(bus)
    proxy.set_duplicate(3)  # 同一条消息发送3次
    proxy.send("n0", "n1", {"test": 1})
    # 依次取出3条消息
    msg1 = bus.recv("n1", timeout=0.2)
    msg2 = bus.recv("n1", timeout=0.2)
    msg3 = bus.recv("n1", timeout=0.2)
    msg4 = bus.recv("n1", timeout=0.2)
    assert msg1 is not None and msg2 is not None and msg3 is not None
    assert msg4 is None  # 只有3条，第四条为空
    print("✅ 消息重复测试通过")


if __name__ == "__main__":
    test_delay()
    test_drop()
    test_kill_node()
    test_partition()
    test_duplicate()
    print("🎉 所有故障原语自测通过")
