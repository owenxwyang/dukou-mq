"""渡口 MQ 的 Python 标准库客户端。每个并发工作线程建议独立创建一个 Client。"""
import http.client
import json
import secrets
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RETRY = {"NOT_LEADER", "NO_QUORUM", "UNAVAILABLE", "BUSY", "NETWORK"}


class MQError(Exception):
    def __init__(self, code, message, request_id=None, reply=None):
        self.code, self.request_id, self.reply = code, request_id, reply or {}
        suffix = f"（请求号 {request_id}）" if request_id else ""
        super().__init__(f"{code} · {message}{suffix}")


def request_id():
    return secrets.token_hex(12)


def exchange(port, path, body=None, timeout=2.1, headers=None):
    """直连回环地址，不读取代理、不追随重定向，限定单次 I/O 的超时。"""
    if type(port) is not int or not 1024 <= port <= 65535 or not 0 < timeout <= 30:
        raise ValueError("端口或超时参数越界")
    if path not in ("/v1/status", "/v1/command", "/v1/view", "/_lab/v1"):
        raise ValueError("未知协议路径")
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    h = {"Content-Type": "application/json", "X-Dukou-Client": "1"}
    h.update(headers or {})
    data = None if body is None else json.dumps(body, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    try:
        conn.request("GET" if data is None else "POST", path, data, h)
        response = conn.getresponse()
        raw = response.read(4 * 1024 * 1024 + 1)
        if len(raw) > 4 * 1024 * 1024:
            raise MQError("PROTOCOL", "回复过大")
        value = json.loads(raw)
        if not isinstance(value, dict) or type(value.get("ok")) is not bool:
            raise MQError("PROTOCOL", "收到未知回复")
        return value
    except (OSError, http.client.HTTPException, json.JSONDecodeError, UnicodeError) as exc:
        raise MQError("NETWORK", "连接中断、端口不可用或响应超时") from exc
    finally:
        conn.close()


class Client:
    def __init__(self, ports, cluster=None):
        if len(ports) != 3 or len(set(ports)) != 3 or any(type(p) is not int or not 1024 <= p <= 65535 for p in ports):
            raise ValueError("应有三个不同的回环端口")
        self.ports, self.cluster = list(ports), cluster
        self.leader = 0
        self.retries = 0

    @classmethod
    def local(cls, name="demo"):
        from manage import Cluster
        return Cluster(name).client()

    def one(self, node, path, data=None, timeout=2.1):
        if type(node) is not int or node not in (1, 2, 3):
            raise ValueError("节点应为 1、2、3")
        headers = {"X-Dukou-Cluster": self.cluster} if self.cluster else None
        answer = exchange(self.ports[node-1], path, data, timeout, headers)
        if self.cluster and answer.get("cluster", self.cluster) != self.cluster:
            raise MQError("CLUSTER", "端口对应的集群已变化")
        return answer

    def status(self, node, timeout=0.48):
        return self.one(node, "/v1/status", timeout=timeout)

    def statuses(self):
        results = []
        for n in (1, 2, 3):
            try:
                results.append(self.status(n))
            except MQError as exc:
                results.append({"ok": False, "node": n, "role": "OFFLINE", "error": str(exc)})
        return results

    def request(self, command, timeout=7, *, view=False):
        if not 0 < timeout <= 30:
            raise ValueError("总超时应大于 0 且不超过 30 秒")
        data = dict(command)
        if not view:
            data.setdefault("requestId", request_id())
        key = data.get("requestId")
        until = time.monotonic() + timeout
        last = "未发现主节点"
        first = self.leader or 1
        while time.monotonic() < until:
            queue = [first] + [n for n in (1, 2, 3) if n != first]
            while queue and time.monotonic() < until:
                node = queue.pop(0)
                try:
                    reply = self.one(node, "/v1/view" if view else "/v1/command", data,
                                     max(0.001, min(2.1, until-time.monotonic())))
                except MQError as exc:
                    if exc.code != "NETWORK":
                        raise
                    reply = {"code": exc.code, "error": str(exc)}
                if reply.get("ok"):
                    self.leader = node
                    return reply
                if reply.get("code") not in RETRY:
                    raise MQError(reply.get("code"), reply.get("error"), key, reply)
                self.retries += 1
                last = reply.get("error", last)
                hint = reply.get("leader")
                if hint in queue:
                    queue.remove(hint)
                    queue.insert(0, hint)
            first = first % 3 + 1
            time.sleep(min(0.08, max(0, until-time.monotonic())))
        reason = "查询未完成" if view else "写结果未知，请用同一请求号和参数重试"
        raise MQError("TIMEOUT", f"{reason}。最后一次错误为 {last}", key)

    def write(self, op, topic, request_id=None, timeout=7, **fields):
        cmd = dict(op=op, topic=topic, **fields)
        if request_id is not None:
            cmd["requestId"] = request_id
        return self.request(cmd, timeout)

    def send(self, topic, key, business_id, body, delay_ms=0, request_id=None, timeout=7):
        return self.write("send", topic, request_id, timeout, key=key, businessId=business_id, body=body, delayMs=delay_ms)

    def poll(self, topic, group, member, limit=1, **kwargs):
        return self.write("poll", topic, group=group, member=member, limit=limit, **kwargs)

    def ack(self, topic, group, member, delivery, failed=False, **kwargs):
        return self.write("nack" if failed else "ack", topic, group=group, member=member, delivery=delivery, **kwargs)

    def view(self, op="overview", timeout=7, **fields):
        return self.request(dict(op=op, **fields), timeout, view=True)

    def items(self, topic, group=None):
        """按日志索引逐页查询消息或指定组的死信。多页之间可能发生新写入。"""
        after = 0
        while True:
            q = dict(topic=topic, after=after, limit=100)
            if group is not None:
                q["group"] = group
            page = self.view("dead" if group is not None else "records", **q)
            yield from page["items"]
            if not page["more"]:
                return
            after = page["after"]
