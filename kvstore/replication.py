import threading
import queue
from .node import KVNode, Entry 

#主节点
class Leader:
    def __init__(self, node, outbox_queue):
        self.node = node #KVNode
        self.outbox = outbox_queue #发件箱
        self.seq = 0 #全局自增序号，用来标记这是第几次发送
        self._request_versions = {} #重试时用来判重
        self.dedup_hits = 0 #命中去重的计数

    #写入
    def set(self, key, value, ttl=None, request_id=None):
        #客户端重试带同一个 request_id：直接返回上次的版本，不重复写、不重复发消息
        if request_id is not None and request_id in self._request_versions:
            self.dedup_hits += 1
            return self._request_versions[request_id]

        version = self.node.set(key, value, ttl)
        if request_id is not None: #记住这次请求对应的版本
            self._request_versions[request_id] = version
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
        self.stats = {"received": 0, "applied": 0, "rejected": 0, "error": 0} #收/收下/拒收/出错计数
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    #工作，接收信息
    def _run(self):
        while self.running:
            #【改2】只把"取消息的等待"放进 try，消息处理放到外面
            try:
                msg = self.inbox.get(timeout=0.1)  #最多等待0.1s拿信息
            except queue.Empty:
                continue

            if not self.running: #每隔0.1s检查自身状态
                break

            if msg.get("type") != "replicate":
                continue

            self.stats["received"] += 1 #【改2】

            #单条坏消息只跳过，不能让复制线程静默退出（否则主从此后再不同步）
            try:
                if self.node.apply_replica(msg["key"], msg["entry"]):
                    self.stats["applied"] += 1
                else:
                    self.stats["rejected"] += 1
            except Exception:
                self.stats["error"] += 1
                continue
                
    def stop(self):
        self.running = False
        self.thread.join(timeout=1.0)

    #反熵：用主节点全量快照补齐落后数据，逐条走 apply_replica，版本比较仍然生效
    def resync(self, snapshot):
        applied = 0
        for key, entry in snapshot.items():
            if self.node.apply_replica(key, entry):
                applied += 1
        return applied
