"""真实三 JVM 故障验收。实验实例与用户的普通演示数据完全分开。"""
import argparse
import http.client
import json
import random
import time
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dukou import Client, MQError
from manage import Cluster, NODES, wait_for
from examples.idempotent import record_once
from lab.common import Report, check
from lab.storage import verify_disks


def ms(since):
    return round((time.monotonic()-since)*1000,2)


class Exercise:
    def __init__(self, seed):
        self.report=Report("verify",seed)
        self.group=Cluster(self.report.name)
        self.rng=random.Random(seed)
        self.expected={}
        self.effects={"shipping":{}, "audit":{}}
        self.leaders={}
        self.prefixes={}
        self.commits={n:0 for n in NODES}
        self.serial=0
        self.suffix=self.rng.randrange(100000,999999)
        self.report.summary.update(nodeSeeds=[seed+104729*i for i in NODES])

    def sample(self, label):
        rows=self.c.statuses()
        states=[]
        for s in rows:
            n=s["node"]
            if s["ok"]:
                check(s["commitIndex"]==s["applied"] and s["commitIndex"]>=self.commits[n],f"N{n} 提交或应用回退")
                self.commits[n]=s["commitIndex"]
                h=self.prefixes.setdefault(s["commitIndex"],s["prefixHash"])
                check(h==s["prefixHash"],"同一提交位置的内容不一致")
                if s["role"]=="LEADER":
                    check(self.leaders.setdefault(s["term"],n)==n,"观测到同一任期不同主节点")
            states.append({key:s.get(key) for key in ("node","role","term","leader","lastIndex","commitIndex","prefixHash")})
        self.report.mark(label,nodes=states)
        return rows

    def converge(self):
        def synced():
            rows=self.c.statuses()
            if not all(s["ok"] for s in rows):
                return False
            if len({s["prefixHash"] for s in rows})!=1 or any(s["lastIndex"]!=s["commitIndex"] for s in rows):
                return False
            if sum(s["ready"] for s in rows)!=1:
                return False
            return rows[0]["prefixHash"]
        return wait_for(synced,14,"等待三节点日志收敛",step=0.035)

    def command(self, tag):
        self.serial+=1
        business=f"{self.suffix}-{self.serial:03d}-{tag}"
        return dict(op="send",topic="stream",key="customer-"+str(self.rng.randrange(5)),
                    businessId=business,requestId="pub-"+business,body="订单 "+business,delayMs=0)

    def publish(self, cmd, client=None):
        result=(client or self.c).request(cmd,12)
        check(result["consistency"]=="quorum" and result["commitIndex"]>=result["index"],"未提交即返回成功")
        msg=result["messageId"]
        check(self.expected.setdefault(msg,cmd["businessId"])==cmd["businessId"],"消息身份被覆盖")
        check(len(set(self.expected.values()))==len(self.expected),"重试产生多条业务消息")
        return result

    def consume(self, name):
        effects=self.effects[name]
        seen=[]
        while True:
            batch=self.c.poll("stream",name,"desk",12)["messages"]
            if not batch:
                break
            for item in reversed(batch):
                mid=item["messageId"]
                check(mid not in effects,"已确认的消息被重复投递")
                check(self.expected.get(mid)==item["businessId"],"消费出现未经确认的业务号")
                effects[mid]=item["businessId"]
                seen.append(mid)
                self.c.ack("stream",name,"desk",item["delivery"])
        check(effects==self.expected,f"{name} 组跳过消息")
        return seen

    def lifecycle_guards(self):
        def refuses(action):
            try:
                action()
            except (RuntimeError, ValueError):
                return
            raise AssertionError("脚本安全边界未生效")
        refuses(lambda: Cluster("../demo"))
        refuses(lambda: self.group.start(fresh=True))
        refuses(self.group.clean)
        for n in NODES:
            refuses(lambda: self.group._check_unlocked(n))
        self.report.passed("拒绝路径穿越、覆盖同名实例、清理运行中实例及复用被锁住的目录")

    def validation(self):
        port=self.c.ports[0]
        trials=[("/v1/command",b'{"op":"create","topic":"t","requestId":"bad","partitions":0}',{},400),
                ("/v1/view",b'{"op":"overview","unknown":0}',{},400),
                ("/v1/view",b'{"op":"overview","op":"overview"}',{},400),
                ("/v1/command",b'\xff',{},400),
                ("/v1/command",b" "*32769,{},400),
                ("/v1/view",b'{"op":"overview"}',{"Origin":"http://127.0.0.1:1"},403),
                ("/v1/view",b'{"op":"overview"}',{"Host":"example.invalid"},403),
                ("/v1/view",b'{"op":"overview"}',{"X-Dukou-Cluster":"wrong"},409),
                ("/_raft/v1",b"{}",{},403),("/_lab/v1",b"{}",{},403)]
        for path, body, extra, expected in trials:
            h={"Content-Type":"application/json","X-Dukou-Client":"1"}
            h.update(extra)
            conn=http.client.HTTPConnection("127.0.0.1",port,timeout=2)
            try:
                conn.request("POST",path,body,h)
                res=conn.getresponse()
                check(res.status==expected and not json.loads(res.read())["ok"],f"协议未正确拒绝 {path} {res.status}")
            finally:
                conn.close()
        self.report.passed("格式、未知字段、容量、Origin、Host、集群身份与内部接口限制",rejected=len(trials))

    def test_retry_and_lag(self):
        self.c.write("create","stream",partitions=4)
        leader=self.group.leader()["node"]
        peer=self.rng.choice([n for n in NODES if n!=leader])
        self.c.leader=leader
        cmd=self.command("drop")
        self.group.lab(leader,"drop",requestId=cmd["requestId"])
        before=self.c.retries
        reply=self.publish(cmd)
        check(self.c.retries>before and reply.get("duplicate") and self.group.lab(leader,"probe")["hit"]==cmd["requestId"],
              "丢回复后客户端未复用同一请求")
        conflict=dict(cmd,body="不同内容")
        try:
            self.c.request(conflict)
            raise AssertionError("同请求号不同消息被接收")
        except MQError as e:
            check(e.code=="ID_CONFLICT","冲突错误码不正确")
        self.report.passed("生产已提交后丢回复 · 自动重试只产生一个消息号，改内容则拒绝",
                           message=reply["messageId"],first=reply["originalIndex"],retry=reply["index"])
        self.converge()
        self.group.lab(peer,"isolate",enabled=True)
        self.sample(f"隔离从节点 N{peer}")
        for _ in range(14):
            self.publish(self.command("lag"))
        rows=self.sample("多数派继续提交，记录从节点差距")
        lag=rows[leader-1]["commitIndex"]-rows[peer-1]["commitIndex"]
        check(lag>=14,"从节点未真正落后")
        start=time.monotonic()
        self.group.lab(peer,"isolate",enabled=False)
        self.converge()
        self.report.passed("落后副本自动追赶", node=peer,lag=lag,catchupMs=ms(start))
        self.consume("shipping")
        self.report.passed("切主前第一组已确认，第二组尚未开始",confirmed=len(self.expected))

    def test_crash_during_stream(self):
        old=self.group.leader()["node"]
        gate=threading.Event()
        cmds=[self.command("stream") for _ in range(32)]
        def stream():
            c=self.group.client()
            for index,cmd in enumerate(cmds):
                self.publish(cmd,c)
                if index==3:
                    gate.set()
                time.sleep(0.016)
        with ThreadPoolExecutor(max_workers=1) as pool:
            task=pool.submit(stream)
            check(gate.wait(timeout=5),"发送线程没有进展")
            started=time.monotonic()
            self.group.stop(old,crash=True)
            check(not task.done(),"中断时发送已经结束")
            self.sample(f"连续发送中强制中止 N{old}")
            new=self.group.leader((old,))
            duration=ms(started)
            task.result(timeout=18)
        self.report.passed("连续发送中主节点崩溃，SDK 自动寻找新主继续发送",
                           old=old,leader=new["node"],term=new["term"],messages=len(cmds),failoverMs=duration)
        started=time.monotonic()
        self.group.start(only=old)
        self.converge()
        self.report.passed("强杀节点从盘恢复并补齐日志",recoveryMs=ms(started))
        self.sample("首次强杀后收敛")

    def test_crash_before_reply(self):
        old=self.group.leader()["node"]
        cmd=self.command("hold")
        self.group.lab(old,"hold",requestId=cmd["requestId"])
        c=self.group.client()
        c.leader=old
        with ThreadPoolExecutor(max_workers=1) as pool:
            future=pool.submit(self.publish,cmd,c)
            wait_for(lambda:self.group.lab(old,"probe")["hit"]==cmd["requestId"],4,"等待提交后暂停",0.008)
            check(not future.done(),"提交后暂停窗口无效")
            before=c.status(old)["commitIndex"]
            self.report.mark("主节点已提交，成功回复被暂停，立即强杀", node=old,commit=before,request=cmd["requestId"])
            started=time.monotonic()
            self.group.stop(old,crash=True)
            new=self.group.leader((old,))
            switch=ms(started)
            result=future.result(timeout=13)
        check(result.get("duplicate") and result["originalIndex"]<=before and result["index"]>before,"新主未恢复去重记录")
        self.group.start(only=old)
        self.converge()
        self.report.passed("刚提交未回复时强杀 · 新主重试命中原请求", message=result["messageId"],
                           old=old,leader=new["node"],failoverMs=switch,original=result["originalIndex"],retry=result["index"])

    def expect_rejection(self, node, cmd, view=False):
        try:
            r=self.c.one(node,"/v1/view" if view else "/v1/command",cmd,2.3)
            check(not r["ok"] and r["code"] in {"NO_QUORUM","NOT_LEADER","UNAVAILABLE"},"少数派错误地返回成功")
            return r["code"]
        except MQError as e:
            check(e.code=="NETWORK","非预期拒绝")
            return e.code

    def partition(self):
        self.converge()
        old=self.group.leader()["node"]
        attempted=self.command("minority")
        before=self.c.status(old)["commitIndex"]
        started=time.monotonic()
        self.group.lab(old,"isolate",enabled=True)
        self.report.mark("传输层隔离当前主节点，尝试读和写", node=old,commit=before)
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending=pool.submit(self.expect_rejection,old,attempted)
            failed_read=self.expect_rejection(old,{"op":"overview"},True)
            failure=pending.result(timeout=4)
        isolated=self.c.status(old)
        check(isolated["commitIndex"]==before and isolated["lastIndex"]>before,"未形成可验证的未提交冲突后缀")
        new=self.group.leader((old,))
        duration=ms(started)
        self.c.leader=new["node"]
        for _ in range(5):
            self.publish(self.command("majority"))
        rows=self.sample("旧主未确认的后缀与新主已提交前缀发生冲突")
        check(rows[old-1]["commitIndex"]==before and rows[new["node"]-1]["commitIndex"]>before,"少数派越权推进提交")
        started=time.monotonic()
        self.group.lab(old,"isolate",enabled=False)
        self.converge()
        recovery=ms(started)
        check(attempted["businessId"] not in {m["businessId"] for m in self.c.items("stream")},"旧主的孤立写入没有被回退")
        self.report.passed("旧主隔离拒绝读写 · 多数派切主继续写 · 旧主重连回退冲突",
                           old=old,new=new["node"],read=failed_read,write=failure,failoverMs=duration,
                           catchupMs=recovery,rejectedBusinessId=attempted["businessId"])

    def no_quorum(self):
        old=self.group.leader()["node"]
        peers=[n for n in NODES if n!=old]
        cmd=self.command("uncertain")
        self.converge()
        for p in peers:
            self.group.stop(p,crash=True)
        before=self.c.status(old)["commitIndex"]
        self.sample("同时失去两个从节点，孤立节点不得确认")
        rejected=self.expect_rejection(old,cmd)
        check(self.c.status(old)["commitIndex"]==before,"少数派假提交")
        try:
            self.c.request(cmd,timeout=0.38)
            raise AssertionError("无多数派时 SDK 得到虚假成功")
        except MQError as e:
            check(e.code=="TIMEOUT" and e.request_id==cmd["requestId"],"客户端丢失结果未知的请求号")
        start=time.monotonic()
        self.group.start()
        result=self.publish(cmd)
        self.converge()
        self.report.passed("失去两节点 · 写拒绝及超时 · 恢复后用原请求消解未知结果",
                           rejected=rejected,recoveryMs=ms(start),message=result["messageId"],duplicate=result.get("duplicate",False))
        self.sample("恢复多数后收敛")

    def ack_loss(self):
        c=self.c
        c.write("create","receipts",partitions=1)
        c.send("receipts","k","bill-1","开票完成")
        def poll():
            batch=c.poll("receipts","bills","counter")["messages"]
            check(len(batch)==1,"未收到回执消息")
            return batch[0]
        first=poll()
        folder=self.report.dir/"effects"
        check(record_once(folder,first["businessId"],first["body"]),"第一次效果没有落盘")
        old=self.group.leader()["node"]
        cmd=dict(op="ack",topic="receipts",group="bills",member="counter",delivery=first["delivery"],requestId="discard-ack")
        self.group.lab(old,"discardAck",requestId=cmd["requestId"])
        try:
            c.one(old,"/v1/command",cmd)
            raise AssertionError("ACK 未按计划丢失")
        except MQError as e:
            check(e.code=="NETWORK" and self.group.lab(old,"probe")["hit"]==cmd["requestId"],"未注入 ACK 丢失")
        self.report.mark("业务回执已落盘，故意丢弃到达 Broker 的 ACK", message=first["messageId"],token=first["delivery"])
        return first

    def expired_ack(self, first):
        c=self.c
        until=first["until"]+550
        time.sleep(max(0,(until-c.view()["time"])/1000))
        again=c.poll("receipts","bills","counter")["messages"][0]
        check(again["attempt"]==2 and again["messageId"]==first["messageId"] and again["delivery"]!=first["delivery"],
              "未确认的消息未正确重投")
        check(not record_once(self.report.dir/"effects",again["businessId"],again["body"]),"副作用执行了两次")
        try:
            c.ack("receipts","bills","counter",first["delivery"])
            raise AssertionError("迟到 ACK 穿越租约")
        except MQError as e:
            check(e.code=="STALE_DELIVERY","迟到 ACK 拒绝码错误")
        node=self.group.leader()["node"]
        c.leader=node
        self.group.lab(node,"drop",requestId="drop-after-ack")
        reply=c.ack("receipts","bills","counter",again["delivery"],request_id="drop-after-ack")
        check(reply.get("duplicate") and self.group.lab(node,"probe")["hit"]=="drop-after-ack","ACK 回复丢失后未去重")
        check(c.ack("receipts","bills","counter",again["delivery"])["alreadyAcked"],"重复 ACK 不幂等")
        check(not c.poll("receipts","bills","counter")["messages"],"已确认消息被重发")
        self.report.passed("业务成功但 ACK 丢失，跨重启再次投递 · 回执唯一 · 拒绝迟到 ACK · ACK 回复丢失幂等",
                           first=first["delivery"],second=again["delivery"],effectFiles=len(list((self.report.dir/"effects").glob("*.json"))))

    def restart_with_timers(self):
        c=self.c
        c.write("create","clock",partitions=1)
        delayed=c.send("clock","k","delayed","到期再投",delay_ms=4000)
        poison=c.send("clock","k","bad","等待人工处理")
        first=c.poll("clock","ops","desk",4)["messages"]
        check(len(first)==1 and first[0]["businessId"]=="bad","延迟消息被提前领取")
        first_fail=c.ack("clock","ops","desk",first[0]["delivery"],failed=True)
        self.converge()
        self.sample("待确认、延迟和退避共存，全停前快照")
        self.group.stop()
        check(all(not self.group._running(n) for n in NODES),"全停后仍有节点运行")
        t=time.monotonic()
        self.c=c=self.group.start()
        self.converge()
        self.report.passed("全部停机换动态端口 · 从盘选主并收敛", recoveryMs=ms(t),ports=c.ports)
        self.sample("重启后的提交前缀")
        retry_at=first_fail["retryAt"]
        for attempt in (2,3):
            time.sleep(max(0,(retry_at-c.view()["time"]+30)/1000))
            messages=c.poll("clock","ops","desk",4)["messages"]
            msg=next(m for m in messages if m["messageId"]==poison["messageId"])
            for m in messages:
                if m["messageId"]!=poison["messageId"]:
                    check(m["availableAt"]<=c.view()["time"],"延迟消息在重启后提前到期")
                    c.ack("clock","ops","desk",m["delivery"])
            check(msg["attempt"]==attempt,"重启后重试次数不连续")
            reply=c.ack("clock","ops","desk",msg["delivery"],failed=True)
            check(reply["dead"]==(attempt==3),"错误的死信门槛")
            retry_at=reply["retryAt"]
        check(len(list(c.items("clock","ops")))==1,"死信记录缺失")
        t=time.monotonic()
        self.converge()
        self.group.stop()
        self.c=c=self.group.start()
        self.converge()
        check([m["messageId"] for m in c.items("clock","ops")]==[poison["messageId"]],"死信未跨重启保存")
        time.sleep(max(0,(delayed["availableAt"]-c.view()["time"]+20)/1000))
        messages=c.poll("clock","ops","desk",4)["messages"]
        for item in messages:
            check(item["messageId"]==delayed["messageId"] and c.view()["time"]>=delayed["availableAt"],"死信被自动重投")
            c.ack("clock","ops","desk",item["delivery"])
        state=next(g for g in c.view()["groups"] if g["topic"]=="clock" and g["group"]=="ops")
        check(state["acked"]==1 and state["dead"]==1 and state["partitions"][0]["cursor"]==2,"延迟或死信进度错误")
        replay=c.write("redrive","clock",group="ops",messageId=poison["messageId"])
        msg=c.poll("clock","ops","desk",2)["messages"]
        check(len(msg)==1 and msg[0]["messageId"]==replay["messageId"] and msg[0]["attempt"]==1,"手工重投格式错误")
        c.ack("clock","ops","desk",msg[0]["delivery"])
        audit=c.poll("clock","review","other",8)["messages"]
        check(len(audit)==2 and not any(m["source"] for m in audit),"重投影响到其他消费组")
        for m in audit:
            c.ack("clock","review","other",m["delivery"])
        self.report.passed("两次全停后延迟、退避、三次死信及原组手动重投",
                           attempts=3,source=poison["messageId"],copy=replay["messageId"],windowMs=ms(t))

    def membership(self):
        c=self.c
        c.write("create","teams",partitions=4)
        for i in range(12):
            c.send("teams","key"+str(i),f"T{i}","分区任务")
        c.write("join","teams",group="team",member="b")
        join=c.write("join","teams",group="team",member="a")
        a=c.poll("teams","team","a",16)
        b=c.poll("teams","team","b",16)
        check(join["assigned"]==a["assigned"]==[0,2] and b["assigned"]==[1,3],"分区分配错误")
        for result in (a,b):
            check(result["messages"] and all(m["partition"] in result["assigned"] for m in result["messages"]),
                  "成员越权消费")
        check(len(a["messages"])+len(b["messages"])==12,"分区分配存在遗漏")
        for msg in reversed(a["messages"]):
            c.ack("teams","team","a",msg["delivery"])
        leaving=c.write("leave","teams",group="team",member="b")
        try:
            c.ack("teams","team","b",b["messages"][0]["delivery"])
            raise AssertionError("退出成员仍能确认")
        except MQError as e:
            check(e.code=="STALE_DELIVERY","退出成员拒绝错误")
        time.sleep(0.54)
        again=c.poll("teams","team","a",16)
        check(again["generation"]==leaving["generation"] and again["assigned"]==[0,1,2,3],"退出后分区未转移")
        check({m["messageId"] for m in again["messages"]}=={m["messageId"] for m in b["messages"]},"未确认消息转移错误")
        for msg in again["messages"]:
            c.ack("teams","team","a",msg["delivery"])
        self.report.passed("两成员分区互斥 · 退出重分配 · 旧代投递被拒绝",assigned=[a["assigned"],b["assigned"]],
                           received=[len(a["messages"]),len(b["messages"])],generation=again["generation"])

    def run(self):
        g=self.group
        self.c=g.start(lab=True,fresh=True,seed=self.report.seed)
        try:
            self.converge()
            self.sample("独立三进程启动")
            self.lifecycle_guards()
            self.validation()
            self.test_retry_and_lag()
            self.test_crash_during_stream()
            self.test_crash_before_reply()
            self.partition()
            self.no_quorum()
            receipt=self.ack_loss()
            self.restart_with_timers()
            self.expired_ack(receipt)
            self.membership()
            for name in self.effects:
                self.consume(name)
            check({m["messageId"]:m["businessId"] for m in self.c.items("stream")}==self.expected,"已提交消息与生产回执不符")
            self.report.passed("两组乱序 ACK 后逐 ID 核对，未跳过任何消息", messages=len(self.expected))
            self.converge()
            g.stop()
            self.c=g.start()
            for name in self.effects:
                check(not self.consume(name),"全停重启后重投已确认消息")
            check(not self.c.poll("clock","ops","desk")["messages"],"重启后死信或已确认重投")
            prefix=self.converge()
            self.sample("全部恢复后核对提交位置与内容")
            self.report.passed("已确认位点和去重状态跨全停保存", elections=self.leaders)
        finally:
            g.stop()
        check(all(not g._running(n) for n in NODES),"验收集群进程残留")
        verify_disks(g,self.report,self.expected,self.effects,prefix)
        self.report.finish()
        print(f"原件已停止并保留。核对完可执行 sh clean.sh {g.name} --yes")


def main():
    p=argparse.ArgumentParser(description="隔离三节点故障验收")
    p.add_argument("--seed",type=int,default=20261226,help="合成数据和选举超时的随机种子")
    seed=p.parse_args().seed
    if not 0<=seed<2**31:
        p.error("种子范围为 0 到 2147483647")
    suite=Exercise(seed)
    try:
        suite.run()
    except BaseException as problem:
        suite.report.failed(problem)
        raise


if __name__=="__main__":
    main()
