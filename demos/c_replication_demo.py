"""实验 Leader/Follower ：异步复制、副本宕机、双向分区+消息重复发送三次、磁盘写成功但响应丢失。"""
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import time
import queue
from kvstore.node import KVNode, Entry
from kvstore.replication import Leader, Follower

#创建新的主从节点用于实验
def create_system():
    bus = queue.Queue()                  #收发室，队列
    main_node = KVNode(name="node-0")    #主节点的保险箱
    replica_node = KVNode(name="node-1") #从节点的保险箱
    leader = Leader(main_node, bus)      #主节点
    follower = Follower(replica_node, bus) #从节点
    return main_node, replica_node, bus, leader, follower


def demo_async_replication():
    print("\n=== 验证异步复制（主从延迟） ===")
    main_node, replica_node, bus, leader, follower = create_system()
    
    leader.set("k1", "v1")
    print("主节点写入 k1='v1'后，客户端立刻去从节点读 k1 ->", replica_node.get("k1")) 
    
    time.sleep(1)
    result = replica_node.get("k1")
    print("客户端等待 1s 后，去从节点读 k1 ->", result.value if result else None)
    follower.stop()
   

def exp_1_crash():
    print("\n=== 一个副本突然宕机 ===")
    main_node, replica_node, bus, leader, follower = create_system()

    print("注入故障：从节点宕机后，主节点写入 k2='v2'")
    follower.stop() 
    time.sleep(0.2)
    leader.set("k2", "v2")
    time.sleep(0.2) 

    print("主节点写入情况 k2 ->", main_node.get("k2"))
    print("从节点接收情况 k2 ->", replica_node.get("k2"))
    print("**即从节点挂了不影响主节点写入，但数据会丢失（最终一致性）。")

    #宕机从节点重启后的数据恢复（崩溃恢复）
    #换一个新队列，模拟宕机期间的历史消息已经丢了，所以要用主节点快照补齐
    restarted_node = KVNode(name="node-1-restarted")#新的从节点
    restarted = Follower(restarted_node, queue.Queue())#新的收发室
    print("重启后的从节点 接收情况 k2 ->", restarted_node.get("k2"))
    added = restarted.resync(leader.node.snapshot())#反熵：全量快照补齐
    print(f"用主节点 snapshot 补齐 {added} 条后，从节点 k2 ->", restarted_node.get("k2"))
    if restarted_node.get("k2"):
        print("**即异步复制不负责补历史，宕机期间丢的消息要靠反熵（全量快照）追回来。")
    restarted.stop()


def exp_2_partition_duplicate():
    print("\n=== 网络出现双向分区,消息被重复发送三次 ===")
    main_node, replica_node, bus, leader, follower = create_system()
    
    #主节点正常写入，正常扔入队列
    leader.set("k3", "origin_value")

    #获取断网后积压的信息
    #若不加 timeout，当后台线程抢先把消息拿走，主线程就会在空的队列上陷入永久阻塞（死锁）；加了则可以保证遇到该情况会超时退出
    stuck_msg = bus.get(timeout=1) 
    
    print("正常写入后断网，注入故障：网络恢复，但同一个消息被重复发送了 3 次")
    bus.put(stuck_msg)
    bus.put(stuck_msg)
    bus.put(stuck_msg)
    
    time.sleep(1)
    
    #验证结果
    result = replica_node.get("k3")
    stale_count = replica_node.stats["stale_write"]
    print(f"k3 的最终值是 -> {result.value if result else None}")
    print(f"拦截重复旧数据次数(stale_write) -> {stale_count}")
    print(f"从节点收到 {follower.stats['received']} 条，接受 {follower.stats['applied']} 次，"
          f"拒绝 {follower.stats['rejected']} 次") #三个计数就是幂等的证据
    print("**即版本号机制保证了幂等性。重复的包裹被丢弃，不会产生重复副作用。")
    follower.stop()


def exp_3_out_of_order():
    print("\n=== 消息延迟导致乱序 ===")
    main_node, replica_node, bus, leader, follower = create_system()
    
    #伪造两个版本的消息
    old_entry = Entry(value="version_1_old", version=1)
    new_entry = Entry(value="version_2_new", version=2)
    
    # 新版本瞬间到达
    bus.put({"type": "replicate", "key": "k4", "entry": new_entry})
    
    #旧版本延迟到达
    print("... 旧消息正在网络中延迟传输中，请稍候 10 秒 ...")
    time.sleep(10) 
    bus.put({"type": "replicate", "key": "k4", "entry": old_entry})
    
    time.sleep(1)
    
    #验证结果
    result = replica_node.get("k4")
    stale_count = replica_node.stats["stale_write"]
    print(f"k4 的最终值是 -> {result.value if result else None}")
    print(f"拦截旧数据次数(stale_write) -> {stale_count}")
    print("**即迟到的旧包裹被版本号机制直接丢弃，不覆盖最新值。")
    follower.stop()


def exp_9_response_lost():
    print("\n=== 磁盘写成功，但响应在途中丢失 ===")
    main_node, replica_node, bus, leader, follower = create_system()
    
    request_id = "req-0001"
    print(f"【客户端】发送请求：写入 k5='data'，request_id = {request_id}")
    v1 = leader.set("k5", "data", request_id=request_id)
    print(f"【主节点】写入成功，主节点产生版本 v{v1}，但返回给客户端的响应在网卡丢了。")
    
    print("【客户端】等了 1 秒没收到回执，以为失败了，用同一个 request_id 发起重试...")
    v2 = leader.set("k5", "data", request_id=request_id)
    print(f"【主节点】命中 request_id 去重表，直接返回版本 v{v2}，没有执行第二次写。")

    time.sleep(1) 
    
    #验证结果
    result = replica_node.get("k5")
    stale_count = replica_node.stats["stale_write"]
    print(f"主节点版本号变化：v1={v1}, v2={v2} (版本号相同，证明只执行了一次)")
    print(f"从节点最终的值：{result.value if result else None}")
    #主节点leader设计了_request_versions，对于重试消息会直接拦截，所以从节点只有一条复制消息，没有旧数据可拦
    print(f"从节点拦截旧数据次数(stale_write)：{stale_count}") 
    print(f"request_id 命中去重次数(dedup_hits)：{leader.dedup_hits}")
    print("**即复制层本身不做去重，重试要真正幂等，必须靠主节点入口的 RequestID 判重。")
    print("**对照：如果上面第二次不带 request_id，版本会变成 v2，从节点会收到 2 条消息。")
    follower.stop()


if __name__ == "__main__":
    demo_async_replication()
    exp_1_crash()
    exp_2_partition_duplicate()
    exp_3_out_of_order()
    exp_9_response_lost()
