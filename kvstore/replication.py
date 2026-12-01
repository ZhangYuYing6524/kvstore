import threading
import queue
from .node import KVNode, Entry 

#主节点
class Leader:
    def __init__(self, node, outbox_queue):
        self.node = node #KVNode
        self.outbox = outbox_queue #发件箱
        self.seq = 0 #全局自增序号，用来标记这是第几次发送

    #写入
    def set(self, key, value, ttl=None):
        version = self.node.set(key, value, ttl)
        self.seq += 1

        #使用 raw_entry，绕过 TTL 检查，直接拿底层 Entry
        entry = self.node.raw_entry(key) 
        
        #打包消息并放入发件箱
        msg = {"type": "replicate", "key": key, "entry": entry, "seq": self.seq}
        self.outbox.put(msg) 
        return version #异步，直接返回版本号，无需等待从节点

    #删除
    def delete(self, key):
        version = self.node.delete(key)
        self.seq += 1
        
        # 显式删除后，node 里留下的是墓碑，需要构造一个墓碑 Entry 发给从节点告诉它对应数据已删除
        entry = self.node.raw_entry(key) 
        
        msg = {"type": "replicate", "key": key, "entry": entry, "seq": self.seq}
        self.outbox.put(msg)
        return version


#从节点
class Follower:
    def __init__(self, node, inbox_queue):
        self.node = node
        self.inbox = inbox_queue
        self.running = True #从节点状态
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    #工作，接收信息
    def _run(self):
        while self.running:
            try:
                msg = self.inbox.get(timeout=0.1)  #最多等待0.1s拿信息
                
                if not self.running: #每隔0.1s检查自身状态
                    break

                if msg["type"] == "replicate":
                    #调用apply_replica，从节点收信息并写入
                    self.node.apply_replica(msg["key"], msg["entry"])
            except queue.Empty:
                continue
                
    def stop(self):
        self.running = False
        self.thread.join(timeout=1.0)