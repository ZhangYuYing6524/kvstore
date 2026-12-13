# tests/test_d.py
import unittest
import threading
import time
import sys
import os

# 告诉 Python 去上一级目录找模块
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kvstore.singleflight import SingleFlight


class TestSingleFlight(unittest.TestCase):

    def test_singleflight_basic(self):
        """测试单线程正常获取"""
        sf = SingleFlight()
        result = sf.do("key1", lambda: "hello")
        self.assertEqual(result, "hello")

    def test_singleflight_concurrency(self):
        """测试高并发下只回源一次"""
        sf = SingleFlight()
        call_count = 0
        lock = threading.Lock()

        def slow_loader():
            nonlocal call_count
            with lock:
                call_count += 1
            time.sleep(0.5)
            return "data"

        threads = []
        results = []

        def worker():
            res = sf.do("hot_key", slow_loader)
            results.append(res)

        # 起 50 个线程
        for _ in range(50):
            t = threading.Thread(target=worker)
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        # 断言：loader 只被调用了 1 次
        self.assertEqual(call_count, 1, "回源次数不是 1 次！")
        # 断言：所有线程都拿到了数据
        self.assertEqual(len(results), 50, "有线程没拿到结果！")
        self.assertTrue(all(r == "data" for r in results), "结果不对！")

    def test_singleflight_error_handling(self):
        """测试回源函数报错时，等待的线程也能收到异常，且不会死锁"""
        sf = SingleFlight()

        def error_loader():
            time.sleep(0.2)
            raise ValueError("DB 挂了!")

        errors = []

        def worker():
            try:
                sf.do("error_key", error_loader)
            except ValueError as e:
                errors.append(str(e))

        threads = []
        for _ in range(10):
            t = threading.Thread(target=worker)
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        # 断言：10 个线程都捕获到了异常
        self.assertEqual(len(errors), 10)
        self.assertEqual(errors[0], "DB 挂了!")


if __name__ == '__main__':
    unittest.main()