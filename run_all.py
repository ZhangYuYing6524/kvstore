import sys
import subprocess
from cluster import KVCluster

# ========== 1. 跑所有单元测试 ==========
test_files = [
    "tests/test_a.py",      # A模块：节点、TTL、时钟、删除、快照
    "tests/test_c.py",      # C模块：异步复制、乱序拒绝、删除同步
    "tests/test_d.py",      # D模块：SingleFlight并发保护
    "tests/test_e.py",      # E模块：故障原语底层验证
    # TODO：B模块测试写完后补充
    # "tests/test_b.py",
]

print("=" * 60)
print("🧪 运行单元测试")
print("=" * 60)
all_test_pass = True
for f in test_files:
    print(f"\n运行 {f} ...")
    res = subprocess.run(
        ["python", f],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="ignore"
    )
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
from experiments.exp1_node_crash import Exp1NodeCrash
from experiments.exp2_partition_dup import Exp2PartitionDup
from experiments.exp3_delay_reorder import Exp3DelayReorder
from experiments.exp4_restart_loss import Exp4RestartLoss
from experiments.exp5_migration_crash import Exp5MigrationCrash
from experiments.exp6_hotkey_breakdown import Exp6HotKeyBreakdown
from experiments.exp7_concurrent_cas import Exp7ConcurrentCas
from experiments.exp8_clock_rollback import Exp8ClockRollback
from experiments.exp9_response_loss import Exp9ResponseLoss

experiments = [
    Exp1NodeCrash,
    Exp2PartitionDup,
    Exp3DelayReorder,
    Exp4RestartLoss,
    Exp5MigrationCrash,
    Exp6HotKeyBreakdown,
    Exp7ConcurrentCas,
    Exp8ClockRollback,
    Exp9ResponseLoss,
]

print("\n" + "=" * 60)
print("🧪 运行全部实验")
print("=" * 60)

exp_pass = 0
exp_fail = 0

for exp_cls in experiments:
    cluster = KVCluster()
    cluster.start()
    try:
        exp = exp_cls()
        result_ok = exp.run_full(cluster)
        if result_ok:
            exp_pass += 1
        else:
            exp_fail += 1
    except Exception as e:
        exp_fail += 1
        print(f"❌ {exp_cls.__name__} 运行异常：{e}")
    finally:
        cluster.stop()

print("\n" + "=" * 60)
print(f"📊 汇总：{len(experiments)} 条实验，{exp_pass} 条通过，{exp_fail} 条失败")
print("=" * 60)

if exp_fail == 0:
    print("🎉 全部通过！")
    sys.exit(0)
else:
    print("⚠️  有实验未通过，请检查")
    sys.exit(1)
