"""集群进程与目录管理。没有选举或消息转发职责。仅操作脚本目录下的具名实例。"""
import fcntl
import json
import os
import re
import secrets
import shutil
import signal
import socket
import subprocess
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from dukou import ROOT, Client, MQError, exchange

DATA = ROOT / "data"
JAR = ROOT / "dukou.jar"
NODES = (1, 2, 3)
MAGIC = "dukou-local-1"
SLUG = re.compile(r"[a-z][a-z0-9-]{0,31}")


def atomic(path, text):
    tmp = path.with_name(".tmp-" + secrets.token_hex(8))
    with tmp.open("x", encoding="utf-8") as f:
        os.chmod(tmp, 0o600)
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(path)


def save(path, doc):
    atomic(path, json.dumps(doc, ensure_ascii=False, indent=2) + "\n")


def read(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 8192:
        raise RuntimeError(f"启动标记缺失或异常 · {path.name}")
    return json.loads(path.read_text(encoding="utf-8"))


@contextmanager
def control_lock():
    if DATA.is_symlink():
        raise RuntimeError("数据根目录不能是符号链接")
    DATA.mkdir(mode=0o700, exist_ok=True)
    fd = os.open(DATA / ".control", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def pick_ports():
    sockets = []
    try:
        for _ in NODES:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sockets.append(s)
            s.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in sockets]
    finally:
        for s in sockets:
            s.close()


def wait_for(check, seconds=10, label="等待条件满足", step=0.06):
    end = time.monotonic() + seconds
    while True:
        value = check()
        if value:
            return value
        if time.monotonic() >= end:
            raise RuntimeError(f"{label}超时")
        time.sleep(step)


def fresh_name(prefix):
    return prefix + "-" + secrets.token_hex(4)


class Cluster:
    def __init__(self, name="demo"):
        if not SLUG.fullmatch(name):
            raise ValueError("集群名限 1–32 位小写字母、数字或横线，首位为字母")
        self.name = name
        self.home = DATA / name
        self.manifest = self.home / "cluster.json"
        self.children = {}
        self._check_paths()

    def _check_paths(self):
        for d in [DATA, self.home] + [self.home / f"n{n}" for n in NODES]:
            if d.is_symlink() or (d.exists() and not d.is_dir()):
                raise RuntimeError("拒绝管理链接或异常目录")
        if self.home.resolve().parent != DATA:
            raise RuntimeError("目录不在项目数据区")

    def _info(self):
        self._check_paths()
        if not self.manifest.exists():
            raise RuntimeError(f"找不到集群 {self.name}，请先启动")
        info = read(self.manifest)
        if info.get("magic") != MAGIC or info.get("home") != str(self.home) or info.get("name") != self.name:
            raise RuntimeError("目录标记与启动位置不一致，拒绝操作")
        uuid.UUID(info["cluster"])
        if not re.fullmatch(r"[a-f0-9]{64}", info["peerKey"]) or not re.fullmatch(r"([a-f0-9]{64})?", info["labKey"]):
            raise RuntimeError("集群标记无效")
        Client(info["ports"])
        return info

    def client(self):
        cfg = self._info()
        return Client(cfg["ports"], cfg["cluster"])

    def node_dir(self, n):
        if n not in NODES:
            raise ValueError("节点编号错误")
        return self.home / f"n{n}"

    def _running(self, n):
        """返回匹配的 PID 或 None。无法核验时抛错，不向不明进程发信号。"""
        d = self.node_dir(n)
        path = d / "run.json"
        if not path.exists():
            if (d / "journal").exists() or path.is_symlink():
                raise RuntimeError(f"节点 {n} 缺少可信 PID 标记，保留原件")
            return None
        meta = read(path)
        pid = meta.get("pid")
        if (type(pid) is not int or pid < 2 or meta.get("cwd") != str(d) or meta.get("node") != n
                or meta.get("cluster") != self._info()["cluster"] or not re.fullmatch(r"[a-f0-9]{32}", meta["instance"])):
            raise RuntimeError("进程身份标记错误，拒绝操作")
        child = self.children.get(n)
        if child is not None and child.pid == pid and child.poll() is not None:
            return None
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return None
        command = subprocess.run(["/bin/ps", "-ww", "-p", str(pid), "-o", "stat=,command="],
                                 capture_output=True, text=True, timeout=3).stdout.strip()
        if not command or command.startswith("Z"):
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return None
            if command.startswith("Z"):
                return None
            raise RuntimeError("无法核验进程命令行")
        mark = "-Ddukou.run=" + meta["instance"]
        if mark not in command.split() or f"-jar {JAR} broker" not in command:
            raise RuntimeError(f"PID {pid} 的启动标记不符，未向其发信号")
        cwd = subprocess.run(["/usr/sbin/lsof", "-a", "-p", str(pid), "-d", "cwd", "-Fn"],
                             capture_output=True, text=True, timeout=4).stdout.splitlines()
        if "n" + str(d) not in cwd:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return None
            raise RuntimeError(f"PID {pid} 的工作目录不符，拒绝操作")
        return pid

    def _check_unlocked(self, n):
        # PID 文件与 Java 目录锁相互独立。即使 PID 标记过期，也不删除仍在使用中的 WAL。
        journal = self.node_dir(n) / "journal"
        if journal.is_symlink():
            raise RuntimeError("日志目录为符号链接")
        if not journal.exists():
            return
        file = journal / "node.lock"
        if not file.is_file() or file.is_symlink():
            raise RuntimeError("日志目录锁缺失或异常，拒绝操作")
        fd = os.open(file, os.O_RDWR | os.O_NOFOLLOW)
        try:
            fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("日志目录仍在使用中，拒绝操作") from exc
        finally:
            os.close(fd)

    def _launch(self, n, cfg):
        d = self.node_dir(n)
        self._check_unlocked(n)
        if n in cfg.get("initialized", []) and not (d / "journal").is_dir():
            raise RuntimeError(f"节点 {n} 原有日志缺失，拒绝作为新成员启动")
        if (d / "run.json").exists() and not (d / "journal").is_dir():
            if read(d / "run.json").get("initialized"):
                raise RuntimeError(f"节点 {n} 的已初始化日志目录缺失，拒绝重建")
        instance = secrets.token_hex(16)
        fields = dict(id=n, seed=cfg.get("seed", 20261226) + n * 104729, cluster=cfg["cluster"], peerKey=cfg["peerKey"], labKey=cfg["labKey"], instance=instance)
        fields.update({f"port{i}": cfg["ports"][i-1] for i in NODES})
        atomic(d / "broker.properties", "".join(f"{k}={v}\n" for k, v in fields.items()))
        log = d / "broker.log"
        if log.is_symlink():
            raise RuntimeError("日志不能为符号链接")
        if log.exists() and log.stat().st_size > 512 * 1024:
            log.replace(d / "broker.previous.log")
        java = Path(os.environ["JAVA_HOME"]) / "bin/java" if os.environ.get("JAVA_HOME") else Path("/usr/bin/java")
        if not java.is_file() or not JAR.is_file() or JAR.is_symlink():
            raise RuntimeError("缺少 Java 或 dukou.jar")
        args = [str(java), "-Xms20m", "-Xmx224m", "-Xss1m", "-XX:+UseSerialGC", "-XX:ActiveProcessorCount=2",
                "-Dfile.encoding=UTF-8", "-Djava.awt.headless=true", f"-Ddukou.run={instance}", "-jar", str(JAR), "broker"]
        with log.open("ab") as f:
            proc = subprocess.Popen(args, cwd=d, stdin=subprocess.DEVNULL, stdout=f, stderr=f, start_new_session=True)
        self.children[n] = proc
        meta = dict(node=n, cwd=str(d), pid=proc.pid, cluster=cfg["cluster"], instance=instance,
                    initialized=(d / "journal").is_dir())
        try:
            save(d / "run.json", meta)
        except BaseException:
            # 记录 PID 失败时立即回收刚创建、仍由 Popen 句柄管理的子进程。
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            raise
        return meta

    def _online(self, n, cfg, meta):
        if self.children[n].poll() is not None:
            raise RuntimeError(f"节点 {n} 启动失败，检查 data/{self.name}/n{n}/broker.log")
        try:
            st = exchange(cfg["ports"][n-1], "/v1/status", timeout=0.4)
        except MQError:
            return False
        if st.get("instance") != meta["instance"] or st.get("cluster") != cfg["cluster"]:
            raise RuntimeError("端口上的启动标记不匹配")
        meta["initialized"] = True
        save(self.node_dir(n) / "run.json", meta)
        return True

    def start(self, *, lab=False, fresh=False, only=None, seed=20261226):
        with control_lock():
            self._check_paths()
            created = not self.home.exists()
            if created:
                ports = pick_ports()
                self.home.mkdir(mode=0o700)
                for n in NODES:
                    self.node_dir(n).mkdir(mode=0o700)
                cfg = dict(magic=MAGIC, name=self.name, home=str(self.home), cluster=str(uuid.uuid4()),
                           ports=ports, seed=seed, peerKey=secrets.token_hex(32), labKey=secrets.token_hex(32) if lab else "")
                save(self.manifest, cfg)
            elif fresh:
                raise RuntimeError("同名集群已存在，未覆盖")
            cfg = self._info()
            if lab and not cfg["labKey"]:
                raise RuntimeError("禁止对普通集群开启故障注入")
            live = {n: self._running(n) for n in NODES}
            if not any(live.values()) and not created:
                cfg["ports"] = pick_ports()
                save(self.manifest, cfg)
            launched = {}
            try:
                for n in (NODES if only is None else [only]):
                    if not live[n]:
                        launched[n] = self._launch(n, cfg)
                for n, meta in launched.items():
                    wait_for(lambda: self._online(n, cfg, meta), 15, f"启动节点 {n}")
                    if n not in cfg.setdefault("initialized", []):
                        cfg["initialized"].append(n)
                        save(self.manifest, cfg)
                if only is None:
                    self.leader()
            except BaseException:
                for n in launched:
                    self._stop(n)
                raise
        return self.client()

    def leader(self, exclude=(), seconds=10):
        c = self.client()
        def probe():
            for n in NODES:
                if n in exclude:
                    continue
                try:
                    status = c.status(n)
                    if status["ok"] and status["ready"] and status["role"] == "LEADER":
                        return status
                except MQError:
                    pass
        return wait_for(probe, seconds, "等待主节点")

    def _stop(self, n, *, crash=False):
        pid = self._running(n)
        if pid is None:
            return
        os.kill(pid, signal.SIGKILL if crash else signal.SIGTERM)
        child = self.children.get(n)
        if child and child.pid == pid:
            try:
                child.wait(timeout=5)
                return
            except subprocess.TimeoutExpired:
                pass
        def gone():
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return True
            return False
        try:
            wait_for(gone, 3, f"等待节点 {n} 退出")
        except RuntimeError:
            if self._running(n) == pid:
                os.kill(pid, signal.SIGKILL)
                wait_for(gone, 3, "等待已核验进程退出")

    def stop(self, only=None, *, crash=False):
        with control_lock():
            cfg = self._info()
            if crash and not cfg["labKey"]:
                raise RuntimeError("只允许实验集群模拟崩溃")
            for n in (NODES if only is None else [only]):
                self._stop(n, crash=crash)

    def clean(self):
        """仅清理停止的、具备标记的实例。目录树中出现陌生文件时保留整个目录。"""
        with control_lock():
            self._info()
            if any(self._running(n) for n in NODES):
                raise RuntimeError("集群仍在运行，先停止再清理")
            for n in NODES:
                self._check_unlocked(n)
            allowed = {"cluster.json"}
            for n in NODES:
                d = f"n{n}"
                allowed.update({d, f"{d}/journal"})
                allowed.update(f"{d}/{p}" for p in ("run.json","broker.properties","broker.log","broker.previous.log"))
                allowed.update(f"{d}/journal/{p}" for p in ("log.wal","log.idx","state","state.next","node.lock","torn.bin"))
            for f in self.home.rglob("*"):
                if f.is_symlink() or str(f.relative_to(self.home)) not in allowed or not (f.is_dir() or f.is_file()):
                    raise RuntimeError("目录含陌生文件或链接，拒绝清理")
            shutil.rmtree(self.home)

    def lab(self, n, op, **fields):
        cfg = self._info()
        if not cfg["labKey"] or n not in NODES:
            raise RuntimeError("仅独立实验集群有此功能")
        reply = exchange(cfg["ports"][n-1], "/_lab/v1", dict(op=op, **fields),
                         headers={"X-Dukou-Lab": cfg["labKey"]})
        if not reply["ok"]:
            raise RuntimeError(reply)
        return reply
