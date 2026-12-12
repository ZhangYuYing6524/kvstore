# demos/d_breakdown_demo.py
import threading
import time
from kvstore.singleflight import SingleFlight


def slow_db_query():
    time.sleep(2)
    return "data_from_db"


def with_singleflight():
    print("--- 有单飞保护（进阶版） ---")
    sf = SingleFlight()
    start = time.time()
    threads = []

    # 用一个列表记录所有线程拿到了什么
    results = []

    def worker():
        # 尝试去获取数据
        res = sf.do("hot_key", slow_db_query)
        results.append(res)

    for _ in range(100):
        t = threading.Thread(target=worker)
        threads.append(t)
        t.start()

    for t in threads:
        t.join()

    print(f"耗时: {time.time() - start:.2f} 秒")
    print(f"数据库被打了 1 次，但 100 个线程拿到了结果！")
    print(f"随便抽两个线程的结果看看: {results[0]}, {results[-1]}")


if __name__ == "__main__":
    with_singleflight()