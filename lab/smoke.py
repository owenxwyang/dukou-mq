"""最短端到端试验。可在源码包根目录运行 python3 -B -m lab.smoke。"""
from manage import Cluster, fresh_name, wait_for

def run():
    cluster = Cluster(fresh_name("smoke"))
    print("实例", cluster.name, flush=True)
    c = cluster.start(fresh=True)
    try:
        print("三节点", c.ports, "主节点", cluster.leader()["node"], flush=True)
        c.write("create", "orders", partitions=3)
        sent = c.send("orders", "buyer", "order-1", "包裹已出库", request_id="req-1")
        msg = c.poll("orders", "packers", "desk")["messages"][0]
        ack = c.ack("orders", "packers", "desk", msg["delivery"])
        assert sent["messageId"] == msg["messageId"] and ack["cursor"] == 1
        assert c.view()["groups"][0]["lag"] == 0
        print("发送、领取、确认", sent["messageId"], msg["body"], ack["cursor"], flush=True)
        def converged():
            statuses = c.statuses()
            return all(s["ok"] for s in statuses) and len({s["prefixHash"] for s in statuses}) == 1
        wait_for(converged)
        print("三个已提交前缀一致", c.status(1)["prefixHash"], flush=True)
    finally:
        cluster.stop()
    cluster.clean()
    print("进程已停止，临时集群已清理")

if __name__ == "__main__":
    run()
