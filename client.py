import threading
import time
from collections import defaultdict


class BenchmarkClient:
    def __init__(self, cluster, thread_num: int = 10):
        self.cluster = cluster
        self.thread_num = thread_num
        self.stats = defaultdict(int)
        self.lock = threading.Lock()

    def _worker(self, requests: list):
        """单个工作线程：按列表发请求"""
        for req in requests:
            op, key, value = req
            try:
                if op == "set":
                    self.cluster.master_set(key, value)
                    with self.lock:
                        self.stats["set_count"] += 1
                elif op == "get":
                    res = self.cluster.master_get(key)
                    with self.lock:
                        self.stats["get_count"] += 1
                        if res is not None:
                            self.stats["hit_count"] += 1
            except Exception as e:
                with self.lock:
                    self.stats["error_count"] += 1

    def run(self, requests: list):
        """运行压测，requests是请求列表"""
        self.stats.clear()
        start_time = time.time()

        # 把请求均分给每个线程
        per_thread = len(requests) // self.thread_num
        threads = []
        for i in range(self.thread_num):
            batch = requests[i*per_thread : (i+1)*per_thread]
            t = threading.Thread(target=self._worker, args=(batch,))
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        cost = time.time() - start_time
        self.stats["total_time"] = cost
        self.stats["qps"] = (self.stats["get_count"] + self.stats["set_count"]) / cost
        if self.stats["get_count"] > 0:
            self.stats["hit_rate"] = self.stats["hit_count"] / self.stats["get_count"]
        else:
            self.stats["hit_rate"] = 0
        return self.stats.copy()

    def print_stats(self):
        print("="*40)
        print("📊 压测结果")
        print(f"总耗时: {self.stats['total_time']:.2f}s")
        print(f"QPS: {self.stats['qps']:.2f}")
        print(f"总请求: {self.stats['get_count'] + self.stats['set_count']}")
        print(f"命中率: {self.stats['hit_rate']:.2%}")
        print(f"错误数: {self.stats['error_count']}")
        print("="*40)


# 演示用法
if __name__ == "__main__":
    from cluster import KVCluster
    cluster = KVCluster()
    cluster.start()
    time.sleep(0.5)

    # 构造请求：先写100个key，再读200次
    reqs = []
    for i in range(100):
        reqs.append(("set", f"k{i}", f"v{i}"))
    for i in range(200):
        reqs.append(("get", f"k{i%100}", None))

    client = BenchmarkClient(cluster, thread_num=10)
    client.run(reqs)
    client.print_stats()
    cluster.stop()
