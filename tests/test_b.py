"""B 模块自测：淘汰顺序演示 + 故障 #3、#5 两个测试 + 真节点冒烟。

运行方式（仓库根目录或 tests/ 目录下均可）：
    python tests/test_b.py

- 本地没有 kvstore/node.py 时，用 FakeNode 替身（复刻 A 的关键语义）
- 上传到仓库后，会自动 import A 的真 KVNode 跑冒烟测试
前半段输出是 PPT 第 3 页要的"淘汰顺序实测"，后半段是测试结果。
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from kvstore.eviction import LRUPolicy

try:
    from kvstore.node import KVNode      # 仓库里有 A 的真实现
    _REAL_NODE = KVNode
except ImportError:
    _REAL_NODE = None                    # 本地没有 node.py，真节点冒烟测试跳过


class FakeNode:
    """本地替身：复刻 A 的 node.py 关键语义（set 内弹淘汰名单、命中才通知、
    apply_replica 入口按 version 拒绝陈旧消息）。"""

    def __init__(self, store=None):
        self.data = {}                   # key -> value
        self.versions = {}               # key -> version（A：每个 key 单调递增）
        self.store = store
        self.stats = {"evict": 0, "stale_write": 0}

    def get(self, k):
        e = self.data.get(k)
        if e is None:
            return None
        if self.store is not None:
            self.store.on_access(k)      # 命中才通知，miss 不排名
        return e

    def set(self, k, v, ttl=None):
        self.versions[k] = self.versions.get(k, 0) + 1
        self.data[k] = v
        if self.store is not None:
            for ev in (self.store.on_write(k) or []):   # A 收淘汰名单，自己 pop
                self.data.pop(ev, None)
                self.stats["evict"] += 1
        return self.versions[k]

    def apply_replica(self, op):
        # 复刻 A 的约定：陈旧/重复消息在入口拒绝，不会走到 set()
        k, ver = op["key"], op.get("version", 0)
        if ver <= self.versions.get(k, 0):
            self.stats["stale_write"] += 1
            return ver
        return self.set(k, op.get("value"))

    def snapshot(self):
        return dict(self.data)


def demo_sequence():
    """PPT 第 3 页素材：容量 3 的淘汰顺序实测，逐操作打印排名与淘汰结果。"""
    p = LRUPolicy(capacity=3)
    n = FakeNode(store=p)
    steps = [
        ("set x", lambda: n.set("x", 1)),
        ("set y", lambda: n.set("y", 2)),
        ("set z", lambda: n.set("z", 3)),
        ("get x", lambda: n.get("x")),
        ("set w", lambda: n.set("w", 4)),
        ("get z", lambda: n.get("z")),
    ]
    print("LRU 淘汰顺序实测（容量 3；排名从左到右 = 最久没用 -> 刚刚用过）")
    print("-" * 60)
    for name, fn in steps:
        before = list(p._order)
        fn()
        after = list(p._order)
        gone = [k for k in before if k not in after]
        print("%-8s 排名 %-16s 淘汰 %s" % (name, after, ",".join(gone) if gone else "-"))
    print("-" * 60)
    print("结论：get 也会改排名（x 被救到最新端）；满员时淘汰队头 y（最久没人碰）。")


def test_out_of_order():
    """故障 #3：乱序/重复的旧消息不得污染淘汰排名。

    防线在 A 的 apply_replica 入口：按 version 拒绝陈旧消息（stats["stale_write"]），
    被拒绝的消息不会走到 set() -> on_write()，B 的排名天然不受影响。
    本测试用 FakeNode 复刻该契约；真节点上再由 E 的故障注入联调验证。
    """
    p = LRUPolicy(capacity=2)
    n = FakeNode(store=p)
    n.set("a", 1)
    n.set("b", 2)                    # b 第一次写入，b@v1
    n.set("b", 22)                   # b 更新，b@v2（A 的 version 按 key 单调递增）
    n.get("a")                       # a 刚被用过；排名 [b, a]
    # 迟到 10 秒的旧消息：b 的第一次写入（v1）现在才到
    n.apply_replica({"kind": "set", "key": "b", "value": 2, "version": 1})
    assert n.stats["stale_write"] == 1, "陈旧消息应在入口被拒绝"
    assert list(p._order) == ["b", "a"], "旧消息不许把 b 顶回队尾"
    n.set("c", 3)
    assert n.get("b") is None and n.get("a") is not None, "该淘汰最久没人碰的 b"


def test_partial_snapshot():
    """故障 #5：迁移一半宕机，排名快照不完整时按真实数据重建。"""
    p = LRUPolicy(capacity=10)
    n = FakeNode(store=p)
    for k in "abcd":
        n.set(k, 1)
    state = p.dump()
    state["order"] = state["order"][:2]      # 模拟只迁了一半就宕机
    state["capacity"] = 3                    # 新节点容量只有 3（dump 会带源节点的 10，覆盖之）

    # 迁移场景里 live_keys 由调用方用 node.snapshot() 过滤墓碑/过期得到
    live = {"a", "b", "c", "d"}
    p2 = LRUPolicy(capacity=3)
    evicted = p2.load(state, live)           # 不崩；返回淘汰名单交调用方执行
    assert evicted == ["a"], "补齐排名后应淘汰最旧的 a"
    assert len(p2._order) == 3


def test_real_node_smoke():
    """仓库里跑时：直接挂 A 的真 KVNode 验证钩子契约；本地无 node.py 则跳过。"""
    if _REAL_NODE is None:
        print("[跳过] 本地没有 kvstore/node.py，真节点冒烟测试在上传仓库后自动生效")
        return
    p = LRUPolicy(capacity=2)
    n = _REAL_NODE(name="b-smoke", store=p)
    n.set("a", 1)
    n.set("b", 2)
    n.set("c", 3)                    # 表满，A 应收到淘汰名单并 pop 掉 a
    assert n.stats["evict"] >= 1, "真节点应执行淘汰"
    assert n.get("a") is None, "最旧的 a 应被淘汰"
    assert n.get("b") is not None, "较新的 b 应保留"
    assert n.get("c") is not None, "最新的 c 应保留"


if __name__ == "__main__":
    demo_sequence()
    print()
    test_out_of_order()
    print("[通过] 故障 #3：陈旧消息被 A 的 version 检查拒绝，排名不被污染")
    test_partial_snapshot()
    print("[通过] 故障 #5：迁移快照不完整也能按真实数据重建并返回淘汰名单")
    test_real_node_smoke()
    print()
    print("全部自测通过。把上面的输出截图保存，就是 PPT 第 3 页的实测素材。")
