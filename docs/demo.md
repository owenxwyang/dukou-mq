# 一页演示指引

[返回入口](../README.md) · [理解原理](design.md) · [常见问题](troubleshooting.md)

## 五分钟走完一条消息

1. 在仓库根目录依次运行 `sh build.sh` 和 `sh start.sh`。用终端显示的网址打开概览。查看 3 个 JVM 的节点名、端口、主节点、任期和提交位置。展开「节点详情与存储」，可以比较各节点 WAL 字节和前缀摘要。
2. 进入「消息工作台」，点「创建 orders 示例主题」，按「填入示例」「发送到主题」。记下消息号、分区和偏移。点击下方「查看已提交消息」，检查正文。
3. 选择 `shipping` 和成员 `desk`，拉取后在 12 秒内按「确认成功」。切换至 `audit`，再拉取并确认同一条。两组进度独立。回到概览，展开组名，看每个分区的连续位点与末端位置。
4. 发送一条「延迟 3 秒」的消息，立刻拉取时不可见，到期后再领。在同一组领取并「标记失败」，等 0.5 秒后再领并失败，再等 1 秒后第三次失败。死信出现在「组内进度」。重投产生原组专属的新消息号，原业务 ID 保留。
5. 打开「事件记录」，按主题或动作筛选。执行 `sh stop.sh`，再 `sh start.sh`，打开新地址，确认消费位点及死信状态保留。最后 `sh stop.sh`。想切换主节点，用独立的 `sh demo.sh`。

若之前已有积压，请先用 `sh start.sh lesson --fresh` 创建新实例，用 `sh stop.sh lesson` 停止。演示自带三节点和真实数据目录，操作无需其他服务。

## 命令行

以下示例在默认 `demo` 实例运行，演示主题为 `tickets`。快捷方式 `python3 mq.py --help` 会列出全部动作。

```sh
python3 mq.py create tickets 3
python3 mq.py send tickets '出票完成' --key counter-7 --id BILL-001 --request publish-001
python3 mq.py send tickets '出票完成' --key counter-7 --id BILL-001 --request publish-001
python3 mq.py poll tickets audit desk
```

第二次发送返回相同消息号和 `duplicate=true`。取最后一条命令输出里的 `delivery`。例如若返回 `d5-0`，在租约内执行 `python3 mq.py ack tickets audit desk d5-0`。也可以把 `ack` 换成 `nack`。再次投递会有新投递号。`python3 mq.py dead tickets audit` 查死信。若其中一条消息号为 `m3`，则用 `python3 mq.py redrive tickets audit m3` 重投。投递号和消息号以本次运行输出为准。

## SDK

下面是可复制运行的默认实例样例。多次执行时，前两次写入均复用原始结果。

```sh
python3 -B - <<'PY'
from dukou import Client
c = Client.local()
c.write("create", "notices", partitions=2, request_id="create-notices")
sent = c.send("notices", "store-7", "BILL-007", "订单已完成", request_id="bill-007")
print(sent)
for m in c.poll("notices", "audit", "desk", limit=4)["messages"]:
    print(m["businessId"], m["body"])
    print(c.ack("notices", "audit", "desk", m["delivery"]))
PY
```

运行两遍 `python3 -B -m examples.idempotent`。两条独立发送有不同的消息号、相同的业务号，只创建一份回执。参见[幂等消费者](../examples/idempotent.py)。真实的「业务成功后 ACK 丢失」由 `sh verify.sh` 注入并验证。

