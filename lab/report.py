"""从验证通过的运行生成单文件离线图表，同时保留可单独复算的证据文件。"""
import argparse
import csv
import json
import shutil
from pathlib import Path

from dukou import ROOT
from lab.analyze import analyze, percentiles
from lab.common import check
from manage import SLUG, fresh_name, save

METRICS={"commitMs":"commit_ns","endToEndMs":"receive_ns","ackMs":"ack_ns"}
RESULTS=ROOT/"results"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def read_lines(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def source(name,kind):
    if not SLUG.fullmatch(name) or not name.startswith(kind+"-"):
        raise ValueError("请传入 results 下的实验名")
    path=RESULTS/name
    check(not path.is_symlink() and path.resolve().parent==RESULTS,"实验路径错误")
    summary=read_json(path/"summary.json")
    check(summary["kind"]==kind and summary["passed"],"仅汇总已完成且通过的实验")
    return path,summary


def export(src,dest,files):
    dest.mkdir()
    for filename in files:
        shutil.copyfile(src/filename,dest/filename)


def build(verify,bench):
    v,verification=source(verify,"verify")
    ids=read_json(v/"id-sets.json")
    check(ids["confirmed"]==ids["wal"]==ids["effects"]["audit"]==ids["effects"]["shipping"],"ID 对账失败")
    check(1<=len(bench)<=3 and len(set(bench))==len(bench),"需要 1–3 个不同的压测结果")
    frames=read_json(v/"committed.json")
    for mid,biz in ids["wal"].items():
        record=frames[int(mid[1:])-1]
        check(record["cmd"]["businessId"]==biz and record["cmd"]["topic"]=="stream","消息位置核对失败")
    details=next(row for row in verification["cases"] if "nodes" in row)
    check(len({n["walSHA256"] for n in details["nodes"]})==1,"三个磁盘文件不一致")
    rounds=[]
    stats={b:{k:[] for k in METRICS} for b in [1,8]}
    totals={1:0,8:0}
    files=[]
    for name in bench:
        path,run=source(name,"bench")
        check(run["jarSHA256"]==verification["jarSHA256"],"检测到不同版本的 Broker，不能合并")
        check(analyze(path/"samples.csv")==run["profiles"],"从原始时间戳复算出的结果不一致")
        if rounds:
            for k in ("payloadBytes","window","blockSize","warmupPerBatch","order","seed","partitions","os","arch","python"):
                check(run[k]==rounds[0][k],"测量条件不一致 "+k)
        with (path/"samples.csv").open(encoding="utf-8",newline="") as f:
            windows=set()
            for row in csv.DictReader(f):
                if row["phase"]!="measure":
                    continue
                b=int(row["batch"])
                check(int(row["payload_bytes"])==run["payloadBytes"] and row["outcome"]=="ok","存在不可合并样本")
                for key,column in METRICS.items():
                    stats[b][key].append(int(row[column])-int(row["send_ns"]))
                if row["block"] not in windows:
                    windows.add(row["block"])
                    totals[b]+=int(row["block_end_ns"])-int(row["block_start_ns"])
        rounds.append(run)
        files.append(path)
    combined=[]
    for b in (1,8):
        profiles=[p for r in rounds for p in r["profiles"] if p["batch"]==b]
        row={k:sum(p[k] for p in profiles) for k in ("samples","successful","failures","timeouts")}
        check(row["successful"]==len(stats[b]["commitMs"]),"成功量不一致")
        row.update(batch=b,seconds=round(totals[b]/1e9,6),throughput=round(row["successful"]*1e9/totals[b],2))
        for key,series in stats[b].items():
            row[key]=percentiles(series)
        combined.append(row)
    report=RESULTS/fresh_name("report")
    report.mkdir()
    export(v,report/"verify",["summary.json","timeline.jsonl","committed.json","id-sets.json"])
    for i,path in enumerate(files,1):
        export(path,report/("bench-"+str(i)),["summary.json","timeline.jsonl","samples.csv"])
    save(report/"combined.json",dict(runs=bench,verification=verify,profiles=combined,jarSHA256=verification["jarSHA256"]))
    doc=dict(verify=verification,history=read_lines(v/"timeline.jsonl"),nodes=details["nodes"],rounds=rounds,
             combined=combined,series=stats,ids=ids,commitTimes={str(e["index"]):e["time"] for e in frames})
    data=json.dumps(doc,ensure_ascii=False,separators=(",",":")).replace("<","\\u003c").replace(">","\\u003e")
    template=Path(__file__).with_name("report.tpl").read_text(encoding="utf-8")
    (report/"index.html").write_text(template.replace("@@EXPERIMENTS@@",data),encoding="utf-8")
    print(f"离线报告 results/{report.name}/index.html")
    return report


if __name__=="__main__":
    parser=argparse.ArgumentParser(description="将同一 JAR 的真实验收与压测结果汇总成离线网页")
    parser.add_argument("--verify",required=True)
    parser.add_argument("--bench",nargs="+",required=True)
    args=parser.parse_args()
    build(args.verify,args.bench)

