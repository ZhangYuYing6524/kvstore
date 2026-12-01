"""测试 Leader/Follower 的异步复制链路、删除同步和生命周期。"""
import os
import sys
import time
import queue
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from kvstore.node import KVNode, Entry
from kvstore.replication import Leader, Follower

 #创建一套干净的测试环境
def create_test_env():
    bus = queue.Queue()
    main_node = KVNode(name="test-main", sweep_interval=None)
    replica_node = KVNode(name="test-replica", sweep_interval=None)
    leader = Leader(main_node, bus)
    follower = Follower(replica_node, bus)
    return main_node, replica_node, bus, leader, follower


#测试1：测试异步复制是否能成功
def test_1_async_replication():
    main_node, replica_node, bus, leader, follower = create_test_env()
    
    leader.set("k1", "v1")
    assert replica_node.get("k1") is None  #立刻读，由于异步读不到
    
    time.sleep(0.5)
    assert replica_node.get("k1").value == "v1" #等待后再读，从节点可读到
    
    follower.stop()
    print("  ok  test_1_async_replication")


#测试2:删除是否同步，墓碑是否生效
def test_2_replicate_delete():
    main_node, replica_node, bus, leader, follower = create_test_env()
    
    leader.set("k2", "v2")
    time.sleep(0.5) #写入并等同步
    assert replica_node.get("k2") is not None
    
    leader.delete("k2")  #主节点执行删除
    time.sleep(0.5)

    assert replica_node.get("k2") is None #查看从节点，已同步删除，读不到

    assert replica_node.raw_entry("k2").deleted is True #墓碑生效
    
    follower.stop()
    print("  ok  test_2_replicate_delete")


#测试3：从节点宕机后，是否接收新信息
def test_3_follower_graceful_stop():
    main_node, replica_node, bus, leader, follower = create_test_env()
    
    follower.stop() #从节点宕机
    time.sleep(0.2)
    
    leader.set("k3", "v3") #主机点写入
    time.sleep(0.5)
    
    assert replica_node.get("k3") is None #从节点宕机，故无新信息
    print("  ok  test_3_follower_graceful_stop")


#测试4：（e.g.网络延迟的情况下）是否能根据版本号判断信息并做出正确操作
def test_4_out_of_order_rejection():
    main_node, replica_node, bus, leader, follower = create_test_env()
    
    #直接向总线塞入两个乱序包裹
    new_entry = Entry(value="v2", version=2)
    old_entry = Entry(value="v1", version=1)
    bus.put({"type": "replicate", "key": "k4", "entry": new_entry})
    bus.put({"type": "replicate", "key": "k4", "entry": old_entry})
    
    time.sleep(0.5)

    assert replica_node.get("k4").value == "v2" #从节点选择接收新版本
    assert replica_node.stats["stale_write"] == 1 #成功拦截旧版本
    
    follower.stop()
    print("  ok  test_4_out_of_order_rejection")


#测试
TESTS = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
if __name__ == "__main__":
    failed = 0
    for t in TESTS:
        try:
            t()
        except AssertionError as e:
            failed += 1
            print(f"  FAIL {t.__name__}: {e}")
    print(f"\n{len(TESTS) - failed}/{len(TESTS)} passed")
    sys.exit(1 if failed else 0)