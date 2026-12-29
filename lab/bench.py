"""单客户端闭环测量。固定同一窗口、正文、逐条 ACK 与多数持久化，仅切换每次拉取上限。"""
import argparse
import csv
import random
import string
import time

from dukou import MQError
from lab.analyze import analyze
from lab.common import Report, instant, check
from manage import Cluster, wait_for

SEED = 20261226
WINDOW = 8
WARMUP = 48
BLOCK = 80
ORDER = (1,8,8,1,8,1,1,8)
PAYLOAD = 256
LIMIT = 60
CLOCK = time.perf_counter_ns
FIELDS = ("phase","block","batch","business_id","message_id","payload_bytes","commit_index",
          "block_start_ns","block_end_ns","send_ns","commit_ns","receive_ns","ack_ns","outcome")


class Bench:
    def __init__(self):
        self.r=Report("bench",SEED)
        self.g=Cluster(self.r.name)
        self.csv=self.r.dir/"samples.csv"
        self.r.summary.update(payloadBytes=PAYLOAD,warmupPerBatch=WARMUP,window=WINDOW,blockSize=BLOCK,
                              order=ORDER,limitSeconds=LIMIT,measuredPerBatch=BLOCK*4,producerWorkers=1,
                              consumerWorkers=1,concurrentRequests=1,partitions=1)
        self.r.store()
        rng=random.Random(SEED)
        self.payloads=["".join(rng.choices(string.ascii_letters+string.digits,k=PAYLOAD)) for _ in range(WARMUP+4*BLOCK)]
        self.seq={1:0,8:0}
        self.origin=CLOCK()

    def now(self):
        return CLOCK()-self.origin

    def budget(self):
        left=(self.deadline-self.now())/1e9
        if left<=0:
            raise TimeoutError("测量达到时限，已停止负载")
        return min(left,5)

    def block(self, phase, idx, batch, count):
        topic=f"load{batch}"
        samples=[]
        start_wall=instant()
        started=self.now()
        try:
            for _ in range(count//WINDOW):
                waiting={}
                for _ in range(WINDOW):
                    serial=self.seq[batch]
                    self.seq[batch]+=1
                    business=f"M{batch}-{serial:05d}"
                    payload=self.payloads[serial]
                    row=dict(phase=phase,block=idx,batch=batch,business_id=business,payload_bytes=len(payload),
                             send_ns=self.now(),outcome="unfinished")
                    samples.append(row)
                    result=self.c.send(topic,"fixed",business,payload,request_id="send-"+business,timeout=self.budget())
                    row.update(commit_ns=self.now(),message_id=result["messageId"],commit_index=result["commitIndex"])
                    waiting[result["messageId"]]=(row,payload)
                while waiting:
                    messages=self.c.poll(topic,"readers","single",batch,timeout=self.budget())["messages"]
                    arrival=self.now()
                    check(len(messages)==min(batch,len(waiting)),"未按指定批大小返回")
                    for m in messages:
                        row,original=waiting.pop(m["messageId"])
                        check(m["body"]==original and m["businessId"]==row["business_id"],"端到端消息内容不符")
                        row["receive_ns"]=arrival
                        self.c.ack(topic,"readers","single",m["delivery"],timeout=self.budget())
                        row.update(ack_ns=self.now(),outcome="ok")
        except (MQError,TimeoutError) as err:
            for row in samples:
                if row["outcome"]!="ok":
                    row["outcome"]="timeout" if isinstance(err,TimeoutError) or err.code=="TIMEOUT" else "failure"
            raise
        finally:
            ended=self.now()
            for row in samples:
                row.update(block_start_ns=started,block_end_ns=ended)
            self.writer.writerows(samples)
            self.out.flush()
            self.r.mark(f"{'预热' if phase=='warmup' else '测量'} · 批量 {batch} · {len(samples)} 条",
                        block=idx,phase=phase,batch=batch,startUtc=start_wall,endUtc=instant(),
                        durationMs=round((ended-started)/1e6,3),successful=sum(row["outcome"]=="ok" for row in samples))

    def switch(self):
        old=self.g.leader()["node"]
        self.c.leader=old
        start=CLOCK()
        self.g.stop(old,crash=True)
        stopped=CLOCK()
        probe=self.c.send("load1","fixed","failover-probe","probe",request_id="probe",timeout=12)
        success=CLOCK()
        check(probe["leader"]!=old,"探针没有切到新主")
        self.r.passed("稳态测量以外 · 强杀主节点至新主首次写入成功",
                      old=old,new=probe["leader"],failoverMs=round((success-start)/1e6,3),
                      afterExitMs=round((success-stopped)/1e6,3),commit=probe["commitIndex"])
        start=CLOCK()
        self.g.start(only=old)
        def recovered():
            nodes=self.c.statuses()
            return all(n["ok"] and n["commitIndex"]>=probe["commitIndex"] for n in nodes) and len({n["prefixHash"] for n in nodes})==1
        wait_for(recovered,15,"等待压测节点恢复",step=0.025)
        self.r.passed("旧主重新启动至三份已提交前缀一致",recoveryMs=round((CLOCK()-start)/1e6,3))

    def run(self):
        self.c=self.g.start(lab=True,fresh=True,seed=SEED)
        try:
            initial=self.g.leader()
            self.c.leader=initial["node"]
            self.r.summary.update(leader=initial["node"],ports=self.c.ports)
            for batch in [1,8]:
                self.c.write("create",f"load{batch}",partitions=1)
            self.deadline=self.now()+int(LIMIT*1e9)
            with self.csv.open("x",newline="",encoding="utf-8") as self.out:
                self.writer=csv.DictWriter(self.out,fieldnames=FIELDS)
                self.writer.writeheader()
                for batch in (1,8):
                    self.block("warmup",-batch,batch,WARMUP)
                retries=self.c.retries
                self.r.summary["measureStartUtc"]=instant()
                for idx,batch in enumerate(ORDER,1):
                    self.block("measure",idx,batch,BLOCK)
                self.r.summary["measureEndUtc"]=instant()
                self.r.summary["sdkRetries"]=self.c.retries-retries
            computed=analyze(self.csv)
            check(all(r["samples"]==BLOCK*4==r["successful"] and not r["timeouts"] and not r["failures"] for r in computed),
                  "测量存在未完成或丢失样本")
            check(self.g.leader()["term"]==initial["term"],"稳态阶段发生意外切主")
            check(all(g["lag"]==0 for g in self.c.view()["groups"]),"测量后仍有积压")
            self.r.summary["profiles"]=computed
            self.r.passed("逐条时间戳复算成功，业务号与消息号唯一，处于同一任期")
            for row in computed:
                print(f"每次拉取 {row['batch']} 条，{row['throughput']} 条/秒，提交 p95 {row['commitMs']['p95']} ms，"
                      f"端到端 p95 {row['endToEndMs']['p95']} ms",flush=True)
            self.switch()
        finally:
            self.g.stop()
        self.g.clean()
        self.r.finish()


def main():
    parser=argparse.ArgumentParser(description="固定 256 字节正文，对比拉取 1 条和 8 条")
    parser.add_argument("--repeat",type=int,choices=[1,2,3],default=1,help="独立重复次数，默认 1，最多 3")
    names=[]
    for _ in range(parser.parse_args().repeat):
        run=Bench()
        try:
            run.run()
        except BaseException as problem:
            if run.csv.exists():
                run.r.summary["partialProfiles"]=analyze(run.csv)
            run.r.failed(problem)
            raise
        names.append(run.r.name)
    print("报告参数 --bench "+" ".join(names))


if __name__=="__main__":
    main()
