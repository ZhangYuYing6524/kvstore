"""B 模块：LRU 淘汰（eviction）。位于 kvstore/ 包内，与 node.py / replication.py 并列。

接入方式（与 A 的 node.py 约定一致）：
    from kvstore.eviction import LRUPolicy

    policy = LRUPolicy(capacity=1000)
    node = KVNode(name="n1", store=policy)   # 构造参数 store 挂载，A 的代码零改动

钩子契约：
- get 命中时 A 调用 on_access(key)（miss 不调用）
- set 成功后 A 调用 on_write(key)，本模块返回"要淘汰的 key 列表"，由 A 负责从
  _data 里 pop。本模块不持有节点引用、不直接删数据。

注意：
- 每个节点单独 new 一个 LRUPolicy，不要多个节点共用同一个实例
- A 的显式 delete（墓碑）和 TTL 过期（懒过期/后台清扫）都不会通知本模块，
  死 key 会留在顺序表里直到排到队头、随淘汰名单返回；A 的 pop(k, None) 对它们
  是安全空操作，因此容量会自动收敛，无需 A 额外配合
- 陈旧/重复消息由 A 在 apply_replica 入口按 version 拒绝（stats["stale_write"]），
  进不到写入路径，本模块不需要再做 version 防御
"""
from collections import OrderedDict


class LRUPolicy:
    def __init__(self, capacity: int = 1000, replica: bool = False):
        self.capacity = capacity
        self.replica = replica          # 副本模式：只记账不淘汰（淘汰决策跟随主节点）
        self._order = OrderedDict()     # key -> 占位；左=最久没用，右=刚刚用过

    # ---------- 钩子一：get 命中时 A 会调用（miss 不调用） ----------
    def on_access(self, key):
        if self.replica:                # 副本看不到主节点的读流量，排名不跟随
            return
        if key in self._order:
            self._order.move_to_end(key)      # 规则①：刚用过的挪到最新端，O(1)

    # ---------- 钩子二：set 成功后 A 会调用；返回本次要淘汰的 key 列表 ----------
    def on_write(self, key, version=None):
        # version 为预留参数：A 目前只传 key；若未来钩子带上 version，
        # 可在此补充"旧消息不挪位"的防御
        if key in self._order:
            self._order.move_to_end(key)
        else:
            self._order[key] = None
        if self.replica:
            return []                   # 副本不自己做淘汰决策
        return self._collect_overflow()

    def _collect_overflow(self):
        """超出容量的最旧 key 列表（规则②：淘汰队头）。

        名单里可能包含已删除/已过期的死 key：它们留在表里只是因为 A 不通知删除，
        排到队头后随名单返回，A 的 _data.pop(k, None) 对它们是安全空操作，
        因此表长与容量自动收敛，不会因此多淘汰活 key。
        """
        overflow = len(self._order) - self.capacity
        if overflow <= 0:
            return []
        evicted = []
        for _ in range(overflow):
            k, _v = self._order.popitem(last=False)   # 队头 = 最久没被碰过，O(1)
            evicted.append(k)
        return evicted

    # ---------- 迁移：导出 / 导入排名 ----------
    def dump(self):
        return {"policy": "lru", "capacity": self.capacity,
                "order": list(self._order.keys())}

    def load(self, state, live_keys):
        """故障 #5 防御：迁移快照可能只传到一半，不能直接信排名。

        state: 对端 dump() 的结果（order 字段可能不完整）
        live_keys: 本节点真实存活的 key 集合，由调用方用 A 的 snapshot() 过滤后传入，例如：
            {k for k, e in node.snapshot().items()
             if not e.deleted and not e.is_expired(node.clock.now())}

        返回值：重建后仍超容量的淘汰名单，由调用方负责从数据里移除。
        """
        self.capacity = state.get("capacity", self.capacity)
        self._order.clear()
        for k in state.get("order", []):   # 排名里有、数据里没有 -> 快照残缺的死条目，丢弃
            if k in live_keys:
                self._order[k] = None
        for k in live_keys:                # 数据里有、排名里没有 -> 当最近使用补到队尾
            if k not in self._order:
                self._order[k] = None
        return self._collect_overflow()    # 补齐后仍超容量，名单交调用方执行
