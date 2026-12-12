import threading
import queue
from .node import KVNode, Entry 

#主节点
class Leader:
    def __init__(self, node, outbox_queue):
        self.node = node #KVNode
        self.outbox = outbox_queue #发件箱
        self.seq = 0 #配合故障注入模块E进行链路追踪，用来在日志中证明确实发生了网络乱序或重复
        self._request_versions = {} #重试时用来判重，保证不重复写入，区别于A的version用于网络延迟判断消息新旧
        self.dedup_hits = 0 #命中去重的计数，用于打印

    #写入
    def set(self, key, value, ttl=None, request_id=None):
        #客户端重试带同一个 request_id：直接返回上次的版本，不重复写、不重复发消息
        if request_id is not None and request_id in self._request_versions:
            self.dedup_hits += 1
            return self._request_versions[request_id]

        version = self.node.set(key, value, ttl)
        if request_id is not None: #成功写入后，记住这次请求对应的版本
            self._request_versions[request_id] = version
        self.seq += 1

        #使用 raw_entry，绕过 TTL 检查，直接拿底层 Entry，保证所有状态变更都能完整同步给从节点
        #如果主节点刚好在数据过期瞬间发生写操作，用 get 会导致复制消息为空
        entry = self.node.raw_entry(key) 
        
        #打包消息并放入发件箱
        msg = {"type": "replicate", "key": key, "entry": entry, "seq": self.seq}
        self.outbox.put(msg) 
        return version #异步，直接返回版本号，无需等待从节点

    #删除
    def delete(self, key):
        version = self.node.delete(key)#调用delete，返回版本号，做墓碑
        self.seq += 1
        
        # 显式删除后，node 里留下的是墓碑，需要构造一个墓碑 Entry 发给从节点告诉它对应数据已删除
        entry = self.node.raw_entry(key) 

       #发送给从节点，告知删除，保证主从一致 
        msg = {"type": "replicate", "key": key, "entry": entry, "seq": self.seq}
        self.outbox.put(msg)
        return version


#从节点
class Follower:
    def __init__(self, node, inbox_queue):
        self.node = node
        self.inbox = inbox_queue
        self.running = True #从节点状态
        self.stats = {"received": 0, "applied": 0, "rejected": 0, "error": 0} #收/收下/拒收/出错计数，用于打印
        self.thread = threading.Thread(target=self._run, daemon=True)#为防止当前线程由于follower接收不到信息死等导致主节点无法进行收发，故开启后台新线程（守护线程，跟随主线程一起退出）
        self.thread.start()

    #工作，接收和处理
    def _run(self):
        while self.running:
            #只把数据获取放进 try，消息处理放到外面
            try:
                msg = self.inbox.get(timeout=0.1)  #在执行取的动作时，如果没有，就原地等，最多等 0.1 秒
            except queue.Empty:
                continue

            if not self.running: #检查自身状态
                break

            if msg.get("type") != "replicate":
                continue

            self.stats["received"] += 1 

            try:
                if self.node.apply_replica(msg["key"], msg["entry"]):#调用A的node.apply_replica的存入方法
                    self.stats["applied"] += 1
                else:
                    self.stats["rejected"] += 1#失败
            except Exception:#单条坏消息只跳过，不能让复制线程静默退出（否则主从此后再不同步，造成静默崩溃）
                self.stats["error"] += 1
                continue
                
    def stop(self):
        self.running = False#停止后台线程，while循环break
        self.thread.join(timeout=1.0)#主线程等待后台线程完全stop，因为收到stop的那一刻还在干别的事没有在自检状态

    #反熵：用主节点全量快照补齐落后数据，逐条走 apply_replica校验版本
    def resync(self, snapshot):
        applied = 0
        for key, entry in snapshot.items():
            if self.node.apply_replica(key, entry):
                applied += 1#计数器，主节点版本的版本更新，就对应更新从节点的数据
        return applied
