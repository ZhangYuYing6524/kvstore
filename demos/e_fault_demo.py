import os
import sys
import time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cluster import KVCluster


def title(n, text):
    print("\n" + "=" * 60)
    print(f"演示 {n}：{text}")
    print("=" * 60)


def get_value(entry):
    """安全取值，节点无数据时返回None字符串，避免报错"""
    return entry.value if entry is not None else "None"


def main():
    # 初始化集群
    cluster = KVCluster()
    cluster.start()
    time.sleep(0.5)

    # ---------- 0. 基准：正常主从同步 ----------
    title(0, "基准场景：正常异步复制")
    print("📝 预测：主节点写入后，短暂延迟，两个从节点均可读到数据")
    cluster.master_set("base_key", "base_value")
    time.sleep(0.3)
    print(f"🔍 实际：主节点 = {get_value(cluster.master_get('base_key'))}")
    print(f"🔍 实际：node-1 = {get_value(cluster.node_get('node-1', 'base_key'))}")
    print(f"🔍 实际：node-2 = {get_value(cluster.node_get('node-2', 'base_key'))}")
    print("💡 解释：异步复制模式下，主节点写入不阻塞，副本在毫秒级延迟后达成最终一致。")

    # ---------- 1. 故障：副本节点宕机 ----------
    title(1, "故障注入：一个副本突然宕机")
    print("📝 预测：主节点写入不受影响，宕机的从节点数据停留在旧值，正常从节点正常同步")
    # 注入故障：杀死 node-1
    cluster.fault.kill_node("node-1")
    time.sleep(0.1)
    cluster.master_set("crash_key", "after_crash")
    time.sleep(0.3)
    print(f"🔍 实际：主节点 = {get_value(cluster.master_get('crash_key'))}")
    print(f"🔍 实际：宕机节点 node-1 = {get_value(cluster.node_get('node-1', 'crash_key'))}")
    print(f"🔍 实际：正常节点 node-2 = {get_value(cluster.node_get('node-2', 'crash_key'))}")
    print("💡 解释：单副本宕机不影响主服务可用性，符合缓存场景的设计取舍；"
          "节点恢复后可通过复制日志补齐数据，符合最终一致性。")
    # 恢复节点
    cluster.fault.recover_node("node-1")
    time.sleep(0.3)

    # ---------- 2. 故障：双向网络分区 ----------
    title(2, "故障注入：主节点与 node-1 双向网络分区")
    print("📝 预测：分区期间主节点写入正常，node-1 数据落后；分区恢复后数据自动同步")
    # 注入故障：开启分区
    cluster.fault.set_partition("node-0", "node-1", enable=True)
    time.sleep(0.1)
    cluster.master_set("partition_key", "during_partition")
    time.sleep(0.3)
    print(f"🔍 分区中：node-1 值 = {get_value(cluster.node_get('node-1', 'partition_key'))}")
    # 恢复分区
    cluster.fault.set_partition("node-0", "node-1", enable=False)
    time.sleep(0.5)
    print(f"🔍 恢复后：node-1 值 = {get_value(cluster.node_get('node-1', 'partition_key'))}")
    print("💡 解释：网络分区是分布式系统典型故障，我们的系统通过版本号机制保证分区恢复后数据收敛，"
          "不会出现冲突脏数据。")

    # ---------- 3. 故障：消息重复发送 ----------
    title(3, "故障注入：消息重复发送3次")
    print("📝 预测：重复消息不会产生副作用，最终数据正确，stale_write 计数增加")
    # 注入故障：消息重复3次
    cluster.fault.set_duplicate(3)
    time.sleep(0.1)
    cluster.master_set("dup_key", "dup_value")
    time.sleep(0.5)
    node1_stats = cluster.get_stats("node-1")
    print(f"🔍 实际：node-1 值 = {get_value(cluster.node_get('node-1', 'dup_key'))}")
    print(f"🔍 实际：node-1 stale_write 计数 = {node1_stats['stale_write']}")
    print("💡 解释：基于版本号的幂等机制保证了重复消息不会覆盖新值、不会产生脏数据，"
          "天然对抗网络重试导致的重复请求。")
    # 关闭重复
    cluster.fault.set_duplicate(1)

    # ---------- 4. 故障：消息延迟 ----------
    title(4, "故障注入：全局消息延迟")
    print("📝 预测：复制延迟变长，从节点数据短暂落后，延迟过后数据一致")
    # 注入故障：增加200ms延迟
    cluster.fault.set_delay(0.2)
    cluster.master_set("delay_key", "delay_value")
    # 立刻读，读不到
    time.sleep(0.1)
    print(f"🔍 写入后100ms：node-1 = {get_value(cluster.node_get('node-1', 'delay_key'))}")
    # 等延迟过去
    time.sleep(0.4)
    print(f"🔍 写入后500ms：node-1 = {get_value(cluster.node_get('node-1', 'delay_key'))}")
    print("💡 解释：异步复制本身就存在延迟，故障注入只是放大了这个特性；"
          "系统保证最终一致，不保证实时一致，是性能与一致性的取舍。")
    # 关闭延迟
    cluster.fault.set_delay(0)

    cluster.stop()
    print("\n✅ 全部故障演示结束。")


if __name__ == "__main__":
    main()
