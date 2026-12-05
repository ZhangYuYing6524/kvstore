import queue
import threading


class MessageBus:
    def __init__(self, node_names: list[str]):
        # 每个节点一个专属输入队列
        self.input_queues = {name: queue.Queue() for name in node_names}
        self.lock = threading.Lock()

    def send_to(self, target_node: str, message: dict) -> None:
        """点对点发消息：给指定节点的输入队列塞一条消息"""
        if target_node in self.input_queues:
            self.input_queues[target_node].put(message)

    def broadcast(self, from_node: str, message: dict) -> None:
        """广播消息：给除了自己之外的所有节点发"""
        with self.lock:
            for name in self.input_queues:
                if name != from_node:
                    self.input_queues[name].put(message.copy())

    def recv(self, node_name: str, timeout: float = 0.1):
        """节点从自己的队列取消息，超时返回None，不阻塞"""
        try:
            return self.input_queues[node_name].get(timeout=timeout)
        except queue.Empty:
            return None
