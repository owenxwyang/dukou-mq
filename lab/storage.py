"""由 Python 独立解码停机后的文件。破坏性样例仅在独立复制的目录中操作。"""
import base64
import hashlib
import json
import os
import shutil
import struct
import subprocess
import uuid
import zlib
from pathlib import Path
from lab.common import check, sha
from manage import JAR, save


def decode(path, node, cluster_id):
    state = (path / "state").read_bytes()
    check(len(state)==64 and zlib.crc32(state[:60])==int.from_bytes(state[60:],"big"),"元数据 CRC 错误")
    magic, version, identity, group, term, vote, commit, count, size, cut = struct.unpack(">III16sQIIIQI",state[:60])
    check((magic, version, identity, group, cut)==(0x44515331,1,node,uuid.UUID(cluster_id).bytes,0),"元数据不匹配")
    wal = (path / "log.wal").read_bytes()
    idx = (path / "log.idx").read_bytes()
    check(len(wal)==size and len(idx)==count*8 and 0<=commit<=count,"文件边界不匹配")
    frames, offsets, prefix = [], [], ""
    pos = 0
    for n in range(1,count+1):
        offsets.append(pos)
        check(pos==struct.unpack_from(">Q",idx,8*(n-1))[0],"重建偏移表不一致")
        magic, v, flags, length, index, epoch, instant, crc = struct.unpack_from(">IHHIQQQI",wal,pos)
        check((magic,v,flags,index)==(0x44514d31,1,0,n) and epoch<=term,"记录头错误")
        check(zlib.crc32(wal[pos:pos+36])==crc,"头部 CRC 错误")
        payload = wal[pos+40:pos+40+length]
        pos += 44+length
        check(zlib.crc32(payload)==struct.unpack_from(">I",wal,pos-4)[0],"负载 CRC 错误")
        if n<=commit:
            row = dict(index=n,term=epoch,time=instant,cmd=json.loads(payload))
            # 实验正文不含会导致 JSON 转义风格差异的控制字符。
            wire = json.dumps(row, ensure_ascii=False, separators=(",",":")).encode()
            prefix = base64.b64encode(hashlib.sha256(prefix.encode()+wire).digest()).decode()
            frames.append(row)
    check(pos==len(wal),"尾部有未解释数据")
    return dict(term=term, vote=vote, commit=commit, last=count, walBytes=len(wal), walSHA256=sha(wal),
                prefixHash=prefix, entries=frames, offsets=offsets)


def extract_messages(frames, topic):
    """先按所有写操作的 requestId 去重。验收主题在首条 send 前已建立，未触及容量。"""
    seen, result = set(), {}
    for event in frames:
        c = event["cmd"]
        key = c.get("requestId")
        if not key or key in seen:
            continue
        seen.add(key)
        if c["op"]=="send" and c["topic"]==topic:
            result["m"+str(event["index"])] = c["businessId"]
    return result


def verify_disks(cluster, report, expected, effects, prefix):
    cfg = cluster._info()
    nodes, originals = [], []
    for n in (1,2,3):
        path = cluster.node_dir(n) / "journal"
        originals.append(path)
        info = decode(path,n,cfg["cluster"])
        records = extract_messages(info["entries"],"stream")
        check(records==expected,f"节点 {n} 已提交的消息集合错误")
        check(info["prefixHash"]==prefix and info["last"]==info["commit"],"节点末尾未收敛")
        nodes.append({k:v for k,v in info.items() if k not in ("entries","offsets")})
        if n==1:
            save(report.dir / "committed.json",info["entries"])
            save(report.dir / "id-sets.json",dict(confirmed=expected,wal=records,effects=effects))
    check(len({n["walSHA256"] for n in nodes})==1,"三份 WAL 没有逐字节收敛")
    report.passed("独立读盘 · 三份 WAL、确认成功的消息和两组消费效果逐 ID 对账", count=len(expected), nodes=nodes)
    inspect_copies(originals[0],cfg,report)


def inspect_copies(original,cfg,report):
    tree = report.dir / "disk-copies"
    tree.mkdir()
    files = ("state","log.wal","log.idx")
    originals = {file:sha((original/file).read_bytes()) for file in files}
    info = decode(original,1,cfg["cluster"])
    # 原件始终保留在已停机实例。每个损坏样例从完整原件另做新副本。
    def copy(label):
        journal = tree / label / "journal"
        journal.mkdir(parents=True)
        for file in files:
            shutil.copyfile(original/file,journal/file)
        return journal
    def inspect(journal, expected_ok):
        java = Path(os.environ["JAVA_HOME"]) / "bin/java" if os.environ.get("JAVA_HOME") else Path("/usr/bin/java")
        proc = subprocess.run([str(java),"-Xmx96m","-XX:+UseSerialGC","-XX:ActiveProcessorCount=1","-Dfile.encoding=UTF-8",
                              "-jar",str(JAR),"check-copy","1",cfg["cluster"]],cwd=journal.parent,timeout=15,
                              capture_output=True,text=True)
        reply = json.loads(proc.stdout)
        check(reply["ok"] is expected_ok and proc.returncode==(0 if expected_ok else 2),f"损坏判定错误 {reply}")
        if expected_ok:
            check(reply["prefixHash"]==info["prefixHash"] and reply["commit"]==info["commit"],"修复越过边界")
        return reply

    rebuilt = copy("index")
    (rebuilt/"log.idx").write_bytes(b"broken-index")
    check(inspect(rebuilt,True)["last"]==info["last"],"重建后末项错误")
    check(sha((rebuilt/"log.idx").read_bytes())==originals["log.idx"],"映射索引重建错误")
    report.passed("索引损坏 · 从 WAL 重建后逐字节匹配")
    torn = copy("torn")
    payload = b'{"op":"tick"}'
    header = struct.pack(">IHHIQQQ",0x44514d31,1,0,len(payload),info["last"]+1,info["term"],info["entries"][-1]["time"]+1)
    part = header+struct.pack(">I",zlib.crc32(header))+payload[:5]
    with (torn/"log.wal").open("ab") as f:
        f.write(part)
    answer = inspect(torn,True)
    check((torn/"torn.bin").read_bytes()==part and sha((torn/"log.wal").read_bytes())==originals["log.wal"],"截尾过多")
    report.passed("未封口末条撕裂 · 仅隔离追加的残片", bytes=len(part), recovery=answer["recovery"])
    for label, name in (("middle","中间负载翻转"),("short","已提交末条缺失"),("state","投票元数据损坏"),("length","记录长度损坏")):
        d = copy(label)
        p = d/("state" if label=="state" else "log.wal")
        damaged = bytearray(p.read_bytes())
        if label=="short":
            del damaged[-2:]
        elif label=="state":
            damaged[39] ^= 1
        else:
            damaged[info["offsets"][info["commit"]//2]+(40 if label=="middle" else 11)] ^= 1
        p.write_bytes(damaged)
        reply=inspect(d,False)
        check(p.read_bytes()==damaged,"故障隔离过程中错误修改数据")
        report.passed(name+" · 拒绝启动且故障文件保持原样", reason=reply["error"])
    check(all(sha((original/file).read_bytes())==digest for file,digest in originals.items()),"试验改动了原件")
    report.passed("所有损坏样例只修改副本", originalSHA256=originals)
