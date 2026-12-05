from cluster import KVCluster
from experiments.exp4_restart_loss import Exp4RestartLoss
import time

cluster = KVCluster()
cluster.start()
time.sleep(0.5)

exp = Exp4RestartLoss()
exp.run_full(cluster)

cluster.stop()
