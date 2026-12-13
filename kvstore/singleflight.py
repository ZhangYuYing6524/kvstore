# kvstore/singleflight.py
import threading

class SingleFlight:
    def __init__(self):
        self._calls = {}
        self._lock = threading.Lock()

    def do(self, key: str, loader_func):
        with self._lock:
            if key in self._calls:
                event, result_holder = self._calls[key]
                is_first = False
            else:
                event = threading.Event()
                # 用一个列表或者字典来装结果，方便多线程共享
                result_holder = {"result": None, "error": None}
                self._calls[key] = (event, result_holder)
                is_first = True

        if not is_first:
            # 我是排队的，等第一个拿完数据
            event.wait(timeout=10)
            # 如果第一个人报错了，我也跟着报错；否则拿他拿回来的结果
            if result_holder["error"]:
                raise result_holder["error"]
            return result_holder["result"]

        # 我是第一个，我去回源
        try:
            result = loader_func()
            result_holder["result"] = result
            return result
        except Exception as e:
            result_holder["error"] = e
            raise e
        finally:
            with self._lock:
                self._calls.pop(key, None)
                event.set() # 唤醒所有等待的线程