# demos/d_hotkey_demo.py
import threading
import time
from kvstore.singleflight import SingleFlight


def simulate_experiment_6():
    print("=== 实验 6：某 key 占 50% 请求 ===")
    print("预测：由于单飞保护，hot_key 只会回源 1 次；")
    print("      normal_key 没有并发冲突，会有 50 个不同的 key 各自回源。\n")

    sf = SingleFlight()
    # 记录每个 key 回源的次数
    loader_calls = {}
    lock = threading.Lock()

    # 模拟回源函数
    def slow_db_query(key):
        with lock:
            loader_calls[key] = loader_calls.get(key, 0) + 1
        time.sleep(0.5)  # 模拟数据库查询耗时
        return f"data_for_{key}"

    def worker(key):
        sf.do(key, lambda: slow_db_query(key))

    threads = []

    # 50 个请求打热点 key
    for _ in range(50):
        threads.append(threading.Thread(target=worker, args=("hot_key",)))

    # 50 个请求打普通 key（注意这里为了模拟占50%请求且不互相干扰，我们用不同的普通 key）
    for i in range(50):
        threads.append(threading.Thread(target=worker, args=(f"normal_key_{i}",)))

    # 全部同时启动！
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    print("--- 实际结果 ---")
    print(f"hot_key 回源次数: {loader_calls.get('hot_key', 0)}")
    print(f"普通 key 的回源总次数: {sum(v for k, v in loader_calls.items() if k.startswith('normal'))}")
    print("\n结论：单飞保护成功拦截了针对热点 Key 的并发击穿，保护了数据库。")


if __name__ == "__main__":
    simulate_experiment_6()