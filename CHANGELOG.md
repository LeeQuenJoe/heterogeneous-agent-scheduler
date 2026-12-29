# 当前版本

## 未发布

- 新增[应用注册与校验接口](docs/agent-interface.md)、条件审阅工作流及[SSH 浏览器实验台](docs/lab.md)。默认文档导读保持兼容。

- 文档应用增加参考段落检索、双 CPU 槽、GPU 请求轮转和多组回放。启动时可独立设置引擎的序列上限。
- 提供硬件资源目录、执行端口和 T1–T4 硬件验证负载。文档工作流分为单篇 langgraph_document_v1 和多篇 langgraph_document_batch_v1，分别验证。
- 支持运行记录校验、七表投影、Perfetto 导出和 GPU 在途上限控制。
- 运行环境与限制见[总体架构](docs/architecture.md)，待验收项见[当前状态](docs/roadmap.md)。
