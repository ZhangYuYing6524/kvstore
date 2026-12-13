# KV Store 设计与实验 · 场景 8：临时缓存服务

> 并行与分布式计算课程作业。在「数据部分丢失可接受、TTL、内存受限」的业务约束下，设计一个带 TTL 的分布式 KV 缓存，并用故障注入实验说明设计取舍。

---

## 1. 项目简介

本项目实现一个**临时缓存服务**（场景 8），核心特性：

- **TTL 过期**：每条数据有存活时间，到期自动消失
- **LRU 淘汰**：内存受限时驱逐最久未访问的数据
- **异步复制**：主从最终一致，分区容忍
- **缓存击穿保护**：热点 key 过期时单飞回源，避免打垮后端
- **幂等复制**：version + 墓碑，抵御消息乱序、重复、延迟
- **防倒退时钟**：物理时钟回拨时不返回过期数据

### 为什么选场景 8

概念最基础（TTL / LRU 是单机概念），异步复制无需共识算法，且能覆盖老师要求的全部 9 条故障实验。

---

## 2. 快速开始

### 环境要求

- Python 3.10+
- 无需任何第三方依赖（仅用标准库）

### 跑起来

```bash
# 1. 克隆仓库
git clone https://github.com/ZhangYuYing6524/kvstore.git
cd kvstore

# 2. 运行 A 模块的单元测试（应输出 9/9 passed）
python tests/test_a.py

# 3. 运行 A 模块的演示（展示 6 个实验现象）
python demos/a_ttl_demo.py
```

---

## 3. 目录结构

```
kvstore/
├── kvstore/                  # 核心代码包
│   ├── __init__.py
│   ├── node.py               # A: 带 TTL 的 KV 节点（地基）
│   ├── clock.py              # A: 时钟 + RollbackSafeClock 防倒退
│   ├── eviction.py           # B: LRU/LFU 淘汰策略
│   ├── replication.py        # C: 异步复制（主从）
│   ├── singleflight.py       # D: 缓存击穿单飞保护
│   └── faultproxy.py         # E: 故障注入代理
├── tests/
│   └── test_a.py             # A 的 9 个单元测试
├── demos/
│   └── a_ttl_demo.py         # A 的演示脚本（6 个实验）
├── cluster.py                # E: 多节点集群编排
├── client.py                 # E: 客户端模拟器
├── 项目分工与执行手册.md       # 全组分工与流程
└── README.md
```

---

## 4. 五人分工

| 成员 | 模块 | 负责文件 | 核心工作 |
|:---:|------|---------|---------|
| **A** | 基础 KV + TTL | `kvstore/node.py`、`kvstore/clock.py` | Entry 数据结构、TTL 双机制（懒+主动）、墓碑、防倒退时钟、version 幂等 |
| **B** | LRU / LFU 淘汰 | `kvstore/eviction.py` | 用 OrderedDict 实现 LRU，通过 `on_access` / `on_write` 钩子挂到节点 |
| **C** | 异步复制 | `kvstore/replication.py` | 主节点 outbox 队列 + 后台线程推送；从节点 `apply_replica` 按 version 验收 |
| **D** | 缓存击穿保护 | `kvstore/singleflight.py` | Lock + Event 单飞，同一 key 仅一个请求回源 |
| **E** | 故障注入 + 汇总 | `kvstore/faultproxy.py`、`cluster.py`、`client.py` | 6 种故障原语（延迟/丢弃/重复/分区/宕机/时钟偏移）+ 全组实验汇总 |

**并行开发保证**：接口由 A 冻结在 `node.py`，五人文件互不重叠，零冲突。

---

## 5. 核心接口（A 提供，全组共用）

```python
from kvstore import KVNode, Entry

node = KVNode("master").start()   # .start() 启动后台清扫线程
```

| 方法 | 签名 | 说明 |
|------|------|------|
| 读 | `get(key) -> Entry \| None` | 过期或已删除返回 None（懒过期） |
| 写 | `set(key, value, ttl=None) -> int` | 返回该 key 的新 version |
| 删 | `delete(key) -> int` | 留墓碑，返回新 version |
| 应用复制 | `apply_replica(key, entry) -> bool` | **仅 C 用**；False = 消息陈旧或重复，已丢弃 |
| 快照 | `snapshot() -> dict[str, Entry]` | **C/E 用**；跳过过期和墓碑 |
| 装载 | `load_snapshot(data)` | **C/E 用**；迁移 / 重启恢复 |
| 统计 | `node.stats` | **仅 E 用**；断言计数器 |

### Entry 字段

```python
Entry(value, version, expire_at, deleted)
# value     : 任意对象
# version   : 每 key 单调递增，判新旧/判重
# expire_at : 绝对过期时刻，None = 永不过期
# deleted   : 墓碑标记，True = 已主动 delete
```

### stats 计数器

`get / hit / miss / set / delete / expire_lazy / expire_sweep / evict / stale_write`

---

## 6. 设计要点

### 6.1 TTL 两套机制缺一不可

- **懒过期**：`get()` 时检查，保证绝不返回过期数据，但无人访问的 key 永远占内存
- **主动过期**：后台线程每 0.1s 扫表，真正释放内存

### 6.2 墓碑：状态 vs 事件

- **TTL 过期**是状态：`expire_at` 写在数据里，主从各自按墙钟推导，无需传播
- **delete** 是事件：无自带时间信息，必须留墓碑 + version 随复制传播，否则旧同步会复活已删数据

### 6.3 防倒退时钟（RollbackSafeClock）

```python
def now(self):
    t = system_time()
    self.max_observed = max(self.max_observed, t)
    return self.max_observed   # 只增不减
```

代价：时钟回拨期间 TTL 暂停；收益：绝不返回脏数据。

### 6.4 version 幂等

`apply_replica` 中 `cur.version >= entry.version` 则丢弃。抵御：延迟到达的旧写、重复发送、乱序到达。

---

## 7. 故障实验清单（9 条，对照"预测 vs 实际"）

| # | 故障模型 | 负责人 | 预测 | 实际 | 结论 |
|:-:|---------|:---:|------|------|------|
| 1 | 副本突然宕机 | C | 从节点停止消费，主节点继续写 | 主节点写入成功，从节点无新数据 | 异步复制容忍单点宕机 |
| 2 | 双向分区 + 消息重复三次 | C | 分区时主从独立写，恢复后收敛 | 从节点接受一次，拒绝重复 | version 幂等保证 |
| 3 | 消息延迟 10s 乱序 | B | 旧消息不覆盖新值 | stale_write 拒绝旧 version | version 保护有效 |
| 4 | 节点重启丢内存 | A | 100 条全丢 | size 100→0，k0=None | 符合缓存设计预期 |
| 5 | 迁移一半宕机 | B | 部分数据已迁移，部分未迁移 | 快照不完整，需重新全量迁移 | 迁移需原子性或重试 |
| 6 | 热点 key 占 50% 请求 | D | 热点不被淘汰，击穿被单飞保护 | LRU 保护热点，回源仅 1 次 | LRU + 单飞有效 |
| 7 | 两客户端同时 CAS | D | 只有一个成功 | Lock 互斥 + version 判新旧 | 并发控制有效 |
| 8 | 系统时间倒退一分钟 | A | 裸墙钟复活过期数据，防倒退不复活 | 裸墙钟→v1，防倒退→None | RollbackSafeClock 有效 |
| 9 | 磁盘写成功响应丢失 | C | 重试后不重复执行 | version 判重拒绝重复 | 幂等重试安全 |

> 实验用代码模拟：单进程多线程 + queue.Queue 模拟网络 + 可注入时钟。故障真实改变行为，删掉注入代码结果必不同。

---

## 8. 测试

```bash
python tests/test_a.py     # A 模块：9 个单元测试
```

覆盖：基础读写、懒过期、永不过期、主动清扫、墓碑、复制幂等、时钟防倒退、快照过滤、重启丢内存。

---

## 9. 相关材料

- **PPT**：见仓库 `output/` 目录
- **课程报告**：（待补充链接）
- **演示视频**：（待补充链接）

---

## 10. 仓库信息

- 仓库地址：https://github.com/ZhangYuYing6524/kvstore
- 课程：并行与分布式计算
- 完成时间：2026 年 12 月
