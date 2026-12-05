class Experiment:
    name = "实验名称"
    prediction = "预测结果"

    def setup(self, cluster):
        """实验前准备：写数据、配置参数"""
        pass

    def inject_fault(self, cluster):
        """注入故障"""
        pass

    def run(self, cluster):
        """运行操作"""
        pass

    def check(self, cluster) -> bool:
        """断言结果是否符合预期，返回True/False"""
        return True

    def conclusion(self, cluster):
        """输出结论解释"""
        return "结论说明"

    def run_full(self, cluster):
        print(f"\n🧪 {self.name}")
        print(f"📝 预测：{self.prediction}")
        self.setup(cluster)
        self.inject_fault(cluster)
        self.run(cluster)
        result = self.check(cluster)
        print(f"✅ 实际结果：{'符合预期' if result else '不符合预期'}")
        print(f"💡 解释：{self.conclusion(cluster)}")
        return result
