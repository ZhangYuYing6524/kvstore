# demos/d_cas_demo.py
import threading
import time


class CASStore:
    """模拟 A 队友写的带有版本号的 Node，实现 CAS (Compare-And-Swap)"""

    def __init__(self):
        self.value = "initial"
        self.version = 1
        self.lock = threading.Lock()

    def get(self):
        return self.value, self.version

    def cas_write(self, expected_version, new_value):
        # 加锁保证原子性
        with self.lock:
            if self.version == expected_version:
                self.value = new_value
                self.version += 1
                return True
            else:
                return False


def simulate_experiment_7():
    print("=== 实验 7：两客户端同时 CAS (并发写) ===")
    print("预测：两个客户端同时读到 v1 并尝试写入。")
    print("      只有一个会成功(版本变成v2)，另一个因为版本过期而失败。\n")

    store = CASStore()
    success_count = 0
    fail_count = 0

    def client_worker(client_id):
        nonlocal success_count, fail_count
        # 1. 读取当前值和版本号
        val, ver = store.get()

        # 稍微停顿一下，模拟真实网络延迟（保证两人都能读到 v1）
        time.sleep(0.1)

        # 2. 尝试用旧版本号去写入新值
        print(f"客户端 {client_id} 尝试用版本 {ver} 写入数据...")
        if store.cas_write(expected_version=ver, new_value=f"value_by_client_{client_id}"):
            with store.lock:  # 共享变量修改加锁
                success_count += 1
            print(f"客户端 {client_id} ✅ 写入成功！")
        else:
            with store.lock:
                fail_count += 1
            print(f"客户端 {client_id} ❌ 写入失败：版本冲突！")

    # 启动两个客户端线程
    t1 = threading.Thread(target=client_worker, args=(1,))
    t2 = threading.Thread(target=client_worker, args=(2,))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    print("\n--- 实际结果 ---")
    print(f"最终库里的值: {store.value} (版本号: {store.version})")
    print(f"成功次数: {success_count}, 失败次数: {fail_count}")
    print("\n结论：在并发写入场景下，基于版本号的 CAS 机制成功阻止了双写覆盖，保证了数据强一致性。")


if __name__ == "__main__":
    simulate_experiment_7()