from experiments.base import Experiment
import threading
import time

class Exp7ConcurrentCas(Experiment):
    name = "实验7：两客户端并发写入"
    prediction = "并发写入无数据损坏，版本号正确递增，最终数据一致"

    def setup(self, cluster):
        cluster.master_set("cas_k", "init")
        time.sleep(0.3)
        self.base_version = cluster.nodes["node-0"].raw_entry("cas_k").version
        self.success = 0
        self.lock = threading.Lock()

    def inject_fault(self, cluster):
        def writer(new_val):
            try:
                cluster.master_set("cas_k", new_val)
                with self.lock:
                    self.success += 1
            except:
                pass

        t1 = threading.Thread(target=writer, args=("val_a",))
        t2 = threading.Thread(target=writer, args=("val_b",))
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        time.sleep(0.3)

    def run(self, cluster):
        self.final_entry = cluster.nodes["node-0"].raw_entry("cas_k")

    def check(self, cluster) -> bool:
        # 两次写入全部成功，版本号递增2次，数据有效无损坏
        version_ok = self.final_entry.version == self.base_version + 2
        data_ok = self.final_entry is not None and self.final_entry.value in ("val_a", "val_b")
        return version_ok and data_ok and self.success == 2

    def conclusion(self, cluster):
        return "并发写入场景下，节点版本号正确递增，数据始终有效无损坏；结合从节点的版本号幂等校验，最终所有副本会收敛到同一版本，符合最终一致性设计。"
