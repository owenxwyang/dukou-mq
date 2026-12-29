"""把“为一个业务号生成一份本地回执”作为全部副作用。用同目录硬链接原子发布。"""
import hashlib
import json
import os
import tempfile
from pathlib import Path
from dukou import Client, ROOT


def record_once(directory, business_id, body):
    """返回 True 表示首次产生效果。最终文件不会以半写状态对读者可见。"""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    name = hashlib.sha256(business_id.encode("utf-8")).hexdigest()
    final = directory / (name + ".json")
    payload = json.dumps({"businessId": business_id, "body": body}, ensure_ascii=False, sort_keys=True).encode()
    with tempfile.NamedTemporaryFile(dir=directory, delete=False) as tmp:
        tmp.write(payload)
        tmp.flush()
        os.fsync(tmp.fileno())
    try:
        try:
            os.link(tmp.name, final)
            return True
        except FileExistsError:
            if final.read_bytes() != payload:
                raise ValueError("同一业务号收到不同内容，保留原回执并停止确认")
            return False
    finally:
        Path(tmp.name).unlink()


def run():
    c = Client.local()
    c.write("create", "receipts", partitions=1)
    c.send("receipts", "counter", "bill-001", "已出票")
    folder = ROOT / "results" / "receipts" / c.cluster
    for msg in c.poll("receipts", "tickets", "desk", 8)["messages"]:
        fresh = record_once(folder, msg["businessId"], msg["body"])
        print(msg["businessId"], "生成一份回执" if fresh else "回执已存在，忽略重复副作用")
        c.ack("receipts", "tickets", "desk", msg["delivery"])


if __name__ == "__main__":
    run()
