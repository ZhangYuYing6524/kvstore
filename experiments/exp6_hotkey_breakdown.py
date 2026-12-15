from experiments.base import Experiment
from kvstore.singleflight import SingleFlight
import threading
import time

class Exp6HotKeyBreakdown(Experiment):
    name = "实验6：热点key缓存击穿"
    prediction = "SingleFlight 生效，并发请求仅触发 1 次回源"

    def setup(self, cluster):
        self.sf = SingleFlight()
        self.load_count = 0
        self.lock = threading.Lock()

    def _slow_loader(self):
        with self.lock:
            self.load_count += 1
        time.sleep(0.3)
        return "hot_data"

    def inject_fault(self, cluster):
        # 模拟50个并发请求同时击穿
        self.results = []
        threads = []
        for _ in range(50):
            def worker():
                res = self.sf.do("hot_key", self._slow_loader)
                self.results.append(res)
            t = threading.Thread(target=worker)
            threads.append(t)
            t.start()
        for t in threads:
            t.join()

    def run(self, cluster):
        pass

    def check(self, cluster) -> bool:
        return self.load_count == 1 and len(self.results) == 50 and all(r == "hot_data" for r in self.results)

    def conclusion(self, cluster):
        return "SingleFlight 将并发的同key请求合并，仅执行一次回源，有效避免热点key击穿导致的数据库压力雪崩。"
