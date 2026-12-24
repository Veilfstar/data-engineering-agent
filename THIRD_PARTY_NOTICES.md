# 第三方源码

上游提交见 `locks/upstream-commits.txt`。本地参考副本在 `vendor/`，保留各自原始许可证和声明。Datus 容器直接构建上传的 Datus Agent 源码并使用其 Apache-2.0 许可及原有 `uv.lock`。

- Datus Plugins 和 Apache Ossie 的许可见对应上游目录。Ossie 的原始 NOTICE 随参考副本保留。
- DataNote 的原始 LICENSE 和 NOTICE 在参考副本根目录。Astronomer Agents 和 dbt Agent Skills 同样保留各自的原始 LICENSE。
- WrenAI 按目录适用不同许可证，具体以参考副本 LICENSE、LICENSE-APACHE-2.0、LICENSE-AGPL-3.0 和 LICENSE-CC-BY-4.0 为准。
- Agentic Data Engineering 归档没有顶层许可证。实施时仅参考契约结构。
- Lever 数据和 Compose 来自 Datus 官方 Quickstart v1 发布包。下载文件及源数据库的哈希见 `locks/data-sha256.txt`。
- `services/semantic-graph` 复用上传归档中的语义图服务。保留原始 MIT 许可证、依赖锁和源码。
