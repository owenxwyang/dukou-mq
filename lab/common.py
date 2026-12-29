"""所有实验只在程序所在目录生成数据和可核验的本地记录。"""
import datetime
import hashlib
import json
import platform
import time
import sys
from dukou import ROOT
from manage import JAR, fresh_name, save


def instant():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def check(condition, cause):
    if not condition:
        raise AssertionError(cause)


class Report:
    def __init__(self, kind, seed):
        self.name = fresh_name(kind)
        self.start = time.monotonic()
        self.dir = ROOT / "results" / self.name
        self.dir.mkdir(parents=True)
        self.seed = seed
        self.log = self.dir / "timeline.jsonl"
        self.summary = dict(seed=seed, kind=kind, started=instant(), passed=False,
                            os=f"{platform.system()} {platform.mac_ver()[0] or platform.release()}",
                            arch=platform.machine(), python=sys.version.split()[0],
                            jarSHA256=sha(JAR.read_bytes()), cases=[])
        self.store()
        print(f"本地证据 results/{self.name} · 种子 {seed}", flush=True)

    def store(self):
        save(self.dir / "summary.json", self.summary)

    def mark(self, title, **details):
        row = dict(at=instant(), elapsedMs=round(1000*(time.monotonic()-self.start),2),
                   seed=self.seed, event=title, **details)
        with self.log.open("a",encoding="utf-8") as out:
            out.write(json.dumps(row, ensure_ascii=False, sort_keys=True)+"\n")
        print(f"{row['elapsedMs']/1000:7.2f}s  {title}", flush=True)

    def passed(self, title, **details):
        self.mark("通过 · "+title, verdict="PASS", **details)
        self.summary["cases"].append(dict(case=title,passed=True,**details))
        self.store()

    def finish(self):
        self.summary.update(passed=True, ended=instant(), elapsedMs=round(1000*(time.monotonic()-self.start),2))
        self.store()
        self.mark("全部通过，已完成进程清理", verdict="PASS")

    def failed(self, error):
        self.summary["error"] = str(error)
        self.store()
        self.mark("失败 · "+str(error), verdict="FAIL")
