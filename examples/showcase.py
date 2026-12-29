"""通过普通客户端产生可观察的合成订单、库存与退货消息。"""
from lab.common import check


def populate(c):
    """全部通过正常生产和消费接口构造演示数据，不修改页面或日志。"""
    import time
    for topic, partitions in [("orders",3),("inventory",2),("returns",3)]:
        c.write("create",topic,partitions=partitions)
    c.send("returns","store-3","RET-0001","退货单需人工复核")
    for i in range(3):
        msg=c.poll("returns","review","desk",1)["messages"][0]
        r=c.ack("returns","review","desk",msg["delivery"],failed=True)
        if i<2:
            time.sleep([0.53,1.03][i])
    check(r["dead"],"演示数据未生成死信")
    for topic, n, prefix, body in [("orders",32,"ORD","新订单已支付"),("inventory",15,"INV","库存更新"),("returns",6,"RET","申请退货")]:
        for i in range(n):
            c.send(topic,"shop-"+str(i%9),f"{prefix}-{i+82:04d}",body,delay_ms=90000 if i==n-1 else 0)
    for topic, name, amount in [("inventory","warehouse",12),("orders","audit",16),("orders","shipping",13)]:
        for m in c.poll(topic,name,"desk",amount)["messages"]:
            c.ack(topic,name,"desk",m["delivery"])
    c.poll("orders","shipping","desk",2)
    c.send("orders","shop-7","ORD-2026","包裹已出库")
    c.send("inventory","shop-7","INV-2026","更新可用库存")


