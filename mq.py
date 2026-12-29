#!/usr/bin/env python3
"""渡口 MQ 命令行。所有默认实例均相对当前脚本目录定位。"""
import argparse
import json
import sys
from dukou import MQError, request_id
from manage import Cluster, fresh_name


class Parser(argparse.ArgumentParser):
    def __init__(self, *args, **kwargs):
        kwargs["add_help"] = False
        super().__init__(*args, **kwargs)
        self.add_argument("-h", "--help", action="help", help="显示当前命令用法")
        self._positionals.title = "位置参数"
        self._optionals.title = "可选参数"

    def format_usage(self):
        return super().format_usage().replace("usage:", "用法")

    def format_help(self):
        return super().format_help().replace("usage:", "用法")

    def error(self, message):
        self.print_usage(sys.stderr)
        for old, new in [("the following arguments are required:", "缺少必填参数"),
                         ("unrecognized arguments:", "无法识别的参数"), ("invalid choice:", "无效选项"),
                         ("choose from", "可选值为"), ("invalid int value:", "整数格式错误"),
                         ("argument ", "参数 "), ("expected one argument", "需要一个值")]:
            message = message.replace(old,new)
        self.exit(2,"参数错误 · "+message+"\n")


def parse():
    p = Parser(prog="mq.py", description="渡口 MQ · 本地三节点教学集群")
    p.add_argument("-c", "--cluster", default="demo", help="集群名，默认 demo")
    sub = p.add_subparsers(dest="action", required=True, title="操作")
    for op, help_text in [("start","启动或恢复集群"),("stop","停止，保留数据"),("clean","清理已停止实例")]:
        q = sub.add_parser(op, help=help_text)
        q.add_argument("name", nargs="?", help="实例名")
        if op == "start":
            q.add_argument("--fresh", action="store_true", help="创建独立的新实例，不覆盖已有数据")
            q.add_argument("--sample", action="store_true", help="新建独立实例并写入三类合成消息，方便直接观察管理台")
        if op == "clean":
            q.add_argument("--yes", action="store_true", required=True, help="仅确认清理此实例")
    sub.add_parser("status", help="本地观测，可能陈旧")
    sub.add_parser("overview", help="多数派确认的业务概览")
    for op, help_text in [("create","创建主题"),("send","发送消息"),("poll","拉取并续租"),
                          ("join","加入组或续租"),("leave","离开组"),("ack","确认成功"),
                          ("nack","确认失败"),("dead","查死信"),("redrive","重投指定死信"),
                          ("records","查已提交消息")]:
        q = sub.add_parser(op, help=help_text)
        q.add_argument("topic", help="主题名")
        if op not in ("records","dead"):
            q.add_argument("--request", help="请求幂等键，重试时复用")
        if op == "create":
            q.add_argument("partitions", type=int, help="分区数 1–16")
        elif op == "send":
            q.add_argument("body", help="正文，最多 4096 字节")
            q.add_argument("--key", required=True, help="分区键")
            q.add_argument("--id", required=True, help="业务 ID")
            q.add_argument("--delay", type=int, default=0, help="延迟毫秒数")
        elif op != "records":
            q.add_argument("group", help="消费组")
            if op == "redrive":
                q.add_argument("message", help="死信消息号")
            elif op != "dead":
                q.add_argument("member", help="成员名")
                if op == "poll":
                    q.add_argument("--limit", type=int, default=1, help="拉取 1–16 条")
                if op in ("ack","nack"):
                    q.add_argument("delivery", help="拉取结果中的投递号")
    return p.parse_args()


def main():
    args = parse()
    op = args.action
    name = getattr(args, "name", None) or args.cluster
    if op == "start" and (args.fresh or args.sample) and not args.name and args.cluster == "demo":
        name = fresh_name("sample" if args.sample else "demo")
    cluster = Cluster(name)
    if op == "start":
        c = cluster.start(fresh=args.fresh or args.sample)
        if args.sample:
            from examples.showcase import populate
            print("正在通过普通客户端产生合成消息…", flush=True)
            try:
                populate(c)
            except BaseException:
                cluster.stop()
                raise
        leader = cluster.leader()["node"]
        print(f"渡口 MQ · {name} · 本地三节点")
        for n, port in enumerate(c.ports, 1):
            print(f"  节点 {n}  127.0.0.1:{port}  " + ("主节点" if n == leader else "从节点"))
        print(f"管理台  http://127.0.0.1:{c.ports[leader-1]}/")
        print(f"查看状态  python3 mq.py -c {name} status")
        print(f"保留数据并停机  sh stop.sh {name}")
        if args.sample:
            print(f"停机后如需清理  sh clean.sh {name} --yes")
        return
    if op == "stop":
        cluster.stop()
        print(f"{name} 已停止，数据保留在 data/{name}")
        return
    if op == "clean":
        if not args.name and args.cluster == "demo":
            raise ValueError("清理时请明确指定实例名，例如 sh clean.sh demo --yes")
        cluster.clean()
        print(f"已清理本地实例 {name}")
        return
    c = cluster.client()
    if op == "status":
        result = c.statuses()
    elif op == "overview":
        result = c.view()
    elif op in ("records","dead"):
        result = list(c.items(args.topic, getattr(args,"group",None)))
    else:
        rid = args.request if args.request is not None else request_id()
        print(f"请求号 {rid}", file=sys.stderr, flush=True)
        fields = {}
        if op == "create":
            fields["partitions"] = args.partitions
        elif op == "send":
            fields = dict(body=args.body, key=args.key, businessId=args.id, delayMs=args.delay)
        else:
            fields["group"] = args.group
            if op == "redrive":
                fields["messageId"] = args.message
            else:
                fields["member"] = args.member
                if op == "poll":
                    fields["limit"] = args.limit
                if op in ("ack","nack"):
                    fields["delivery"] = args.delivery
        result = c.write(op, args.topic, rid, **fields)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError, MQError, OSError) as exc:
        print(f"操作失败 · {exc}", file=sys.stderr)
        sys.exit(1)
