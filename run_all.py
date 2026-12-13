import sys
import subprocess
import time
from cluster import KVCluster

# ========== 1. 跑所有单元测试 ==========
test_files = [
    "tests/test_e.py",
    # TODO：其他人的测试写完后依次加进来
    # "tests/test_a.py",
    # "tests/test_b.py",
    # "tests/test_c.py",
    # "tests/test_d.py",
]

print("="*60)
print("🧪 运行单元测试")
print("="*60)
all_test_pass = True
for f in test_files:
    print(f"\n运行 {f} ...")
    res = subprocess.run([sys.executable, f], capture_output=True, text=True)
    if res.returncode == 0:
        print(f"✅ {f} 通过")
    else:
        print(f"❌ {f} 失败")
        print(res.stdout)
        print(res.stderr)
        all_test_pass = False

if not all_test_pass:
    print("\n❌ 单元测试未全部通过，终止执行")
    sys.exit(1)

# ========== 2. 跑所有实验 ==========
from experiments.exp4_restart_loss import Exp4RestartLoss
from experiments.exp8_clock_rollback import Exp8ClockRollback
# TODO：其他实验写完后依次导入

experiments = [
    Exp4RestartLoss(),
    Exp8ClockRollback(),
    # 其他实验依次加进来
]

print("\n" + "="*60)
print("🧪 运行全部实验")
print("="*60)

cluster = KVCluster()
cluster.start()
time.sleep(0.5)

exp_pass = 0
for exp in experiments:
    try:
        if exp.run_full(cluster):
            exp_pass += 1
    except Exception as e:
        print(f"❌ {exp.name} 运行异常：{e}")

cluster.stop()

print("\n" + "="*60)
print(f"📊 汇总：{len(experiments)} 条实验，{exp_pass} 条通过")
print("="*60)

if exp_pass == len(experiments):
    print("🎉 全部通过！")
    sys.exit(0)
else:
    print("⚠️  有实验未通过，请检查")
    sys.exit(1)
