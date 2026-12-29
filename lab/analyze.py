"""只读原始时间戳，用最近秩算法重新计算指标。可脱离 Broker 运行。"""
import csv
import json
import math
import sys
from pathlib import Path


def percentiles(values):
    times=sorted(values)
    if not times:
        return {}
    return {f"p{p}":round(times[math.ceil(p*len(times)/100)-1]/1e6,3) for p in [50,95,99]}


def analyze(path):
    with Path(path).open(encoding="utf-8",newline="") as f:
        raw=list(csv.DictReader(f))
    results=[]
    for batch in [1,8]:
        rows=[r for r in raw if r["phase"]=="measure" and int(r["batch"])==batch]
        ok=[r for r in rows if r["outcome"]=="ok"]
        windows={}
        for row in rows:
            window=(int(row["block_start_ns"]),int(row["block_end_ns"]))
            if window[1]<=window[0] or windows.setdefault(row["block"],window)!=window:
                raise ValueError("测量区间不一致")
        for row in ok:
            timeline=[int(row[k]) for k in ("block_start_ns","send_ns","commit_ns","receive_ns","ack_ns","block_end_ns")]
            if timeline!=sorted(timeline):
                raise ValueError("样本时间戳次序错误")
        if len({r["message_id"] for r in ok})!=len(ok) or len({r["business_id"] for r in ok})!=len(ok):
            raise ValueError("成功样本 ID 重复")
        total_ns=sum(b-a for a,b in windows.values())
        def elapsed(key):
            return percentiles(int(r[key])-int(r["send_ns"]) for r in ok)
        results.append(dict(batch=batch,samples=len(rows),successful=len(ok),
                            timeouts=sum(r["outcome"]=="timeout" for r in rows),
                            failures=sum(r["outcome"] not in ("ok","timeout") for r in rows),
                            blocks=len(windows),seconds=round(total_ns/1e9,6),
                            throughput=round(len(ok)*1e9/total_ns,2) if total_ns else 0,
                            commitMs=elapsed("commit_ns"),endToEndMs=elapsed("receive_ns"),ackMs=elapsed("ack_ns")))
    return results


if __name__=="__main__":
    if len(sys.argv)!=2:
        raise SystemExit("用法 python3 lab/analyze.py results/bench-实例号/samples.csv")
    print(json.dumps(analyze(sys.argv[1]),ensure_ascii=False,indent=2))
