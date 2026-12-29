# 渡口 MQ

**消息已落盘，主节点却在回复前退出。生产者重试，队列里会有几条消息？**

渡口用三个独立的 Java 进程、三份磁盘日志和一个 Python 客户端复现这个窗口。你可以关掉主节点，看其余两个节点完成选举，再沿着同一个请求号检查提交位置和投递结果。

[打开交互报告](https://owenxwyang.github.io/dukou-mq/) · [查看故障时间线](https://owenxwyang.github.io/dukou-mq/#faults) · [阅读设计](docs/design.md) · [复现实验](docs/experiments.md)

[![本地管理台中的三个节点、主题与消费组](docs/overview.png)](https://owenxwyang.github.io/dukou-mq/)

### 先看一次故障

在线报告使用已保存的实验数据，无需启动集群。到「从生产回执追到消费效果」任选一个消息 ID，核对生产回执、磁盘记录和两个消费组。再去「故障实验时间线」查主节点退出前后发生了什么。上图的管理台在本机启动后可操作。

如果首次写入已提交，新主会在重放时恢复请求号和原始消息号的对应关系。用相同请求号和正文重试，客户端会得到原来的结果。消费端仍可能在处理成功、确认前退出，所以[业务回执](examples/idempotent.py)需要单独做幂等。

## 在本机运行

使用 macOS、JDK 和 Python 3.9+。需要系统的 `ps` 和 `lsof`。构建脚本调用 `javac`，用 Python 标准库打包，无需预装 Maven。请用同一套 JDK 构建与运行，安装了多套时可指定 `JAVA_HOME`。

```sh
git clone https://github.com/owenxwyang/dukou-mq.git
cd dukou-mq
sh build.sh
sh demo.sh
```

演示会启动独立实例，依次演示双组消费、延迟、死信、主节点切换与旧节点追赶，最后停机并保留实验数据。要手动发消息，运行 `sh start.sh --sample`，打开终端打印的本地地址。结束时使用同一终端打印的具名停止命令。

[五分钟操作指南](docs/demo.md) · [故障排查](docs/troubleshooting.md) · [协议和错误码](docs/protocol.md)

## 代码从哪里读起

| 问题 | 实现 |
| --- | --- |
| 少数派为什么不能确认写入？ | [选举与日志复制](src/main/java/mq/Raft.java) |
| 如何恢复已提交的指令？ | [磁盘日志](src/main/java/mq/DiskJournal.java) 和 [状态机](src/main/java/mq/Machine.java) |
| 超时后怎样保留请求号？ | [Python 客户端](dukou.py) |
| 怎样验证切主后消息没有丢失？ | [故障注入](lab/verify.py) 和 [独立日志解码](lab/storage.py) |

## 验证

```sh
python3 -B -m unittest discover -s tests
python3 -B -m lab.smoke
sh verify.sh --seed 20261226
sh bench.sh --repeat 3
```

另可用 Maven 3.9+ 运行 `mvn test` 执行 Java 测试，首次运行需下载测试依赖。故障实验会终止本次实验中的 JVM，使用独立数据目录。不要提交或分享 `data/` 与 `results/`，其中可能包含实例凭据和本机记录。

[三轮同机压测](combined.json)中，每次拉取 1 条和 8 条各有 960 条测量样本，端到端 P95 分别为 65.715 ms 和 37.082 ms。这里的端到端指从生产者发出到消费者收到。负载固定为单客户端、256 字节消息、逐条确认，结果只适用于这一组条件。

## 适用范围

本项目用于可信本机上的分布式系统实验。三个节点共享一台主机，固定成员、单复制组，每个节点的 WAL 上限为 32 MiB 或 40,000 条记录。尚未实现快照、压缩、在线扩容、跨机容灾或外部事务。请只用合成数据。
