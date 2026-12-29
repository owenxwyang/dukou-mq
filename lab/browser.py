"""独立无界面 Chrome 的端到端回归。使用管道控制，不监听调试端口，不访问用户配置。"""
import json
import subprocess
import tempfile

from dukou import ROOT
from manage import Cluster, wait_for
from lab.common import Report, check
from examples.showcase import populate


def main():
    r=Report("browser",20261226)
    g=Cluster(r.name)
    c=g.start(lab=True,fresh=True,seed=r.seed)
    try:
        leader=g.leader()["node"]
        url=f"http://127.0.0.1:{c.ports[leader-1]}/"
        r.mark("三个真实进程已就绪，使用独立无界面浏览器",ports=c.ports,leader=leader)
        with tempfile.TemporaryDirectory(prefix="browser-",dir=r.dir) as temp:
            proc=subprocess.Popen(["node","lab/browser.mjs",url,str(r.dir),temp],cwd=ROOT,
                                  text=True,stdout=subprocess.PIPE,stdin=subprocess.PIPE,stderr=None)
            try:
                for line in proc.stdout:
                    event=json.loads(line)
                    action=event.pop("action")
                    if action=="seed":
                        populate(c)
                        proc.stdin.write("ready\n"); proc.stdin.flush()
                    elif action=="switch":
                        g.stop(leader,crash=True)
                        new=g.leader((leader,))
                        r.mark("关闭已载入页面的主节点，浏览器应自动改用新主",old=leader,new=new["node"])
                        proc.stdin.write("ready\n"); proc.stdin.flush()
                    elif action=="restore":
                        g.start(only=leader)
                        wait_for(lambda: len({i.get("prefixHash") for i in c.statuses()})==1,10,"等待恢复")
                        proc.stdin.write("ready\n"); proc.stdin.flush()
                    elif action=="pass":
                        r.passed(event.pop("title"),**event)
                check(proc.wait(timeout=15)==0,"无界面浏览器断言失败")
            finally:
                if proc.poll() is None:
                    proc.stdin.close()
                    try:
                        proc.wait(timeout=8)
                    except subprocess.TimeoutExpired:
                        proc.terminate()
                        proc.wait(timeout=5)
        records=list(c.items("parcels"))
        check({m["businessId"] for m in records}=={"PKG-001","PKG-002","PKG-003"},"浏览器操作未持久化")
        r.passed("SDK 复核管理台的真实提交", records=len(records))
    except BaseException as e:
        r.failed(e)
        raise
    finally:
        g.stop()
    g.clean()
    r.finish()


if __name__=="__main__":
    main()
