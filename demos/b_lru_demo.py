"""B 模块演示：LRU 淘汰。

运行方式（仓库根目录）：
    python demos/b_lru_demo.py

演示三件事：
1. 容量满时谁被淘汰（淘汰顺序实测）
2. 读命中也会改变排名（LRU 与 FIFO 的区别）
3. 淘汰名单由 B 返回、A 执行，B 不碰数据
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from kvstore.eviction import LRUPolicy

try:
    from kvstore.node import KVNode
except ImportError:            # 本地预览用替身，接口与 A 的 node.py 一致
    KVNode = None


class _FakeNode:
    def __init__(self, store):
        self.data, self.ver, self.store = {}, {}, store
        self.stats = {"evict": 0}

    def get(self, k):
        if k not in self.data:
            return None
        self.store.on_access(k)
        return self.data[k]

    def set(self, k, v, ttl=None):
        self.ver[k] = self.ver.get(k, 0) + 1
        self.data[k] = v
        for ev in (self.store.on_write(k) or []):
            self.data.pop(ev, None)
            self.stats["evict"] += 1
        return self.ver[k]


def _make(capacity):
    policy = LRUPolicy(capacity=capacity)
    node = KVNode(name="b-demo", store=policy) if KVNode else _FakeNode(policy)
    return policy, node


def _rank(policy):
    return "[" + ", ".join(policy._order.keys()) + "]"


def _keys(node):
    """A 的真节点用 _data，本地替身用 data，两种都兼容（只读，不修改）。"""
    data = getattr(node, "_data", None)
    if data is None:
        data = getattr(node, "data", {})
    return sorted(data)


def demo_evict_order():
    print("=" * 62)
    print("演示 1：容量 3，满了之后淘汰谁")
    print("排名从左到右 = 最久没用 → 刚刚用过")
    print("-" * 62)
    policy, node = _make(3)
    for name, act in [
        ("set x", lambda: node.set("x", 1)),
        ("set y", lambda: node.set("y", 2)),
        ("set z", lambda: node.set("z", 3)),
        ("get x", lambda: node.get("x")),
        ("set w", lambda: node.set("w", 4)),
    ]:
        before = set(policy._order)
        act()
        gone = before - set(policy._order)
        print("  %-6s 排名 %-16s 淘汰 %s" % (name, _rank(policy), "、".join(gone) or "—"))
    print("-" * 62)
    print("  说明：set w 时仓库已满，被删的是 y —— 它插入后一次都没被访问过；")
    print("        x 只是因为被 get 了一次，就躲过了这次淘汰。")


def demo_read_matters():
    print()
    print("=" * 62)
    print("演示 2：只是读一下，也能救命（LRU 与 FIFO 的分界）")
    print("-" * 62)
    policy, node = _make(2)
    node.set("a", 1)
    node.set("b", 2)
    print("  写入 a、b 之后        排名 %s" % _rank(policy))
    node.get("a")
    print("  读一次 a 之后          排名 %s" % _rank(policy))
    node.set("c", 3)
    print("  再写入 c 触发淘汰      排名 %s" % _rank(policy))
    print("-" * 62)
    print("  说明：淘汰的是 b 而不是 a。如果读不改排名（FIFO），被删的会是 a。")
    print("        这就是 B 必须挂在 get 上的原因。")


def demo_evict_list():
    print()
    print("=" * 62)
    print("演示 3：淘汰由 B 决策、A 执行，B 不接触数据")
    print("-" * 62)
    policy, node = _make(3)
    for k in "abcd":
        node.set(k, 1)
    print("  连续写入 a b c d，容量 3")
    print("  当前排名              %s" % _rank(policy))
    print("  当前数据 key          %s" % _keys(node))
    print("  累计淘汰次数          %d" % node.stats["evict"])
    print("  被淘汰的 key          %s" % (sorted(set("abcd") - set(_keys(node))) or "—"))
    print("-" * 62)
    print("  说明：on_write 返回要淘汰的 key 列表，由 A 在自己的锁内从数据里移除；")
    print("        B 只维护排名，不持有节点引用，也不会绕开 A 直接改数据。")


if __name__ == "__main__":
    if KVNode is None:
        print("（未找到 kvstore/node.py，使用内置替身演示；仓库内运行会用 A 的真实节点）\n")
    demo_evict_order()
    demo_read_matters()
    demo_evict_list()
    print()
    print("演示结束。")
