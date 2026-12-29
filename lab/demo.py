"""单命令、真实时间、真实进程演示。每次使用新实例，退出时保留磁盘数据。"""
import time
from manage import Cluster, fresh_name, wait_for


def run():
    start = time.monotonic()
    def say(section, detail):
        print(f"{time.monotonic()-start:6.2f}s  {section:<7}  {detail}", flush=True)

    cluster = Cluster(fresh_name("tour"))
    say("创建", f"{cluster.name} · 全新独立数据目录")
    c = cluster.start(fresh=True, lab=True)
    try:
        leader = cluster.leader()
        say("三节点", " · ".join(f"N{i} 127.0.0.1:{port}" for i, port in enumerate(c.ports, 1)))
        say("选举", f"N{leader['node']} 当选，任期 {leader['term']}，多数派已提交首条记录")
        topic = "orders"
        c.write("create", topic, partitions=3)
        sent = {}
        for i, body in enumerate(["拣货完成", "地址需要复核", "发货提醒"], 1):
            biz = f"ORDER-{i:02}"
            item = c.send(topic, "shop-7", biz, body, delay_ms=2800 if i == 3 else 0, request_id=f"send-{i}")
            sent[biz] = item
            say("写入", f"{biz} → {item['messageId']} · P{item['partition']} / {item['offset']} · {body}" +
                ("（延迟 2.8 秒）" if i == 3 else ""))
        for group in ("shipping", "audit"):
            batch = c.poll(topic, group, "desk", 8)["messages"]
            assert [m["businessId"] for m in batch] == ["ORDER-01","ORDER-02"], batch
            for msg in batch:
                failed = group == "shipping" and msg["businessId"] == "ORDER-02"
                c.ack(topic, group, "desk", msg["delivery"], failed=failed)
            say(group, "已独立领取前两条，延迟消息尚不可见。"+("第二条 NACK" if group=="shipping" else "均 ACK"))
        for attempt, wait in ((2,0.53),(3,1.03)):
            time.sleep(wait)
            msg = c.poll(topic,"shipping","desk",1)["messages"][0]
            assert msg["attempt"] == attempt and msg["businessId"] == "ORDER-02"
            result = c.ack(topic,"shipping","desk",msg["delivery"],failed=True)
            say("重试", f"{msg['messageId']} 第 {attempt} 次投递失败 → " + ("死信" if result["dead"] else "退避 1 秒"))
        dead = list(c.items(topic,"shipping"))
        assert [m["businessId"] for m in dead] == ["ORDER-02"] and not list(c.items(topic,"audit"))
        say("死信", f"shipping 有 {len(dead)} 条，audit 为 0")
        now = c.view()["time"]
        time.sleep(max(0,(sent["ORDER-03"]["availableAt"] - now + 40)/1000))
        for group in ("shipping","audit"):
            msg = c.poll(topic,group,"desk",1)["messages"][0]
            assert msg["businessId"] == "ORDER-03"
            c.ack(topic,group,"desk",msg["delivery"])
            say("延迟到期", f"{group} 收到并确认 {msg['messageId']}")
        old = cluster.leader()["node"]
        say("关主", f"关闭 N{old}，不修改系统网络")
        cluster.stop(old)
        new = cluster.leader(exclude=(old,))
        assert new["term"] > leader["term"]
        say("切主", f"N{new['node']} 当选，任期 {new['term']}")
        extra = c.send(topic,"shop-7","ORDER-04","切换后继续发货",request_id="after-switch")
        say("继续写入", f"ORDER-04 → {extra['messageId']}，提交位置 {extra['commitIndex']}")
        for group in ("shipping","audit"):
            messages = c.poll(topic,group,"desk",8)["messages"]
            assert [m["businessId"] for m in messages] == ["ORDER-04"]
            c.ack(topic,group,"desk",messages[0]["delivery"])
        cluster.start(only=old)
        def equal():
            states = c.statuses()
            if all(s["ok"] for s in states) and len({s["prefixHash"] for s in states})==1:
                return states[0]["commitIndex"]
        commit = wait_for(equal, 12, "等待旧主追赶")
        say("追赶", f"N{old} 恢复，三份已提交前缀摘要一致，位置 {commit}")
        send_again = c.send(topic,"shop-7","ORDER-04","切换后继续发货",request_id="after-switch")
        assert send_again["duplicate"] and send_again["messageId"] == extra["messageId"]
        assert len(list(c.items(topic))) == 4
        say("去重", f"原请求重发仍返回 {extra['messageId']}，总数仍为 4")
        say("演示通过","两个组独立确认，延迟、退避、死信、故障切换和追赶均已核对")
    finally:
        cluster.stop()
        say("已停机",f"保留数据。重看 sh start.sh {cluster.name}  ·  清理 sh clean.sh {cluster.name} --yes")


if __name__ == "__main__":
    run()
