"""无网络单测。仅使用临时实例及模拟的进程信息。"""
import os
import subprocess
import tempfile
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import manage
from dukou import Client, MQError, ROOT
from examples.idempotent import record_once

PORTS=[17001,17002,17003]


class ClientTests(unittest.TestCase):
    def test_redirect_timeout_then_dedup(self):
        c=Client(PORTS)
        with patch("dukou.exchange",side_effect=[
                {"ok":False,"code":"NOT_LEADER","leader":3},
                MQError("NETWORK","响应丢失"),
                {"ok":True,"duplicate":True,"messageId":"m4"}]) as stub:
            result=c.send("orders","shop","job","打包")
        self.assertTrue(result["duplicate"])
        self.assertEqual([call.args[0] for call in stub.call_args_list],[17001,17003,17002])
        self.assertEqual(1,len({call.args[2]["requestId"] for call in stub.call_args_list}))

    def test_validation_failure_not_retried(self):
        with patch("dukou.exchange",return_value={"ok":False,"code":"ID_CONFLICT","error":"冲突"}) as stub:
            with self.assertRaises(MQError) as e:
                Client(PORTS).write("create","t","key",partitions=1)
        self.assertEqual("key",e.exception.request_id)
        self.assertEqual(1,stub.call_count)

    def test_bench_script_forwards_repeat_flag(self):
        target=ROOT/"target"
        target.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=target) as tmp:
            echo=Path(tmp)/"python3"
            echo.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
            echo.chmod(0o700)
            env=dict(os.environ,PATH=tmp+":"+os.environ["PATH"])
            call=subprocess.run(["sh",str(ROOT/"bench.sh"),"--repeat","3"],capture_output=True,text=True,timeout=4,env=env)
            self.assertEqual(0,call.returncode)
            self.assertEqual(["-B","-m","lab.bench","--repeat","3"],call.stdout.splitlines())

    def test_client_checks_port_and_timeout(self):
        for ports in (["127.0.0.1",2,3],[11000,11000,22222],[1,2,3],[10000,20000,65536]):
            with self.assertRaises(ValueError):
                Client(ports)
        with self.assertRaises(ValueError):
            Client(PORTS).request({"op":"poll"},-1)


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        target=ROOT/"target"
        target.mkdir(exist_ok=True)
        folder=tempfile.TemporaryDirectory(dir=target)
        self.addCleanup(folder.cleanup)
        self.root=Path(folder.name)
        override=patch.object(manage,"DATA",self.root/"data")
        override.start()
        self.addCleanup(override.stop)
        self.g=manage.Cluster("test-a")
        self.g.home.mkdir(parents=True)
        self.info=dict(magic=manage.MAGIC,name="test-a",home=str(self.g.home),ports=PORTS,
                       cluster=str(uuid.uuid4()),peerKey="a"*64,labKey="")
        manage.save(self.g.manifest,self.info)
        for n in manage.NODES:
            self.g.node_dir(n).mkdir()
        self.one=self.g.node_dir(1)
        self.meta=dict(cwd=str(self.one),node=1,cluster=self.info["cluster"],instance="f"*32,pid=12345)
        manage.save(self.one/"run.json",self.meta)

    def test_pid_reuse_and_wrong_cwd_no_signal(self):
        matching=f"S java -Ddukou.run={'f'*32} -jar {manage.JAR} broker"
        for command in ("S unrelated-process",matching):
            with patch("manage.os.kill") as sig, patch("manage.subprocess.run",side_effect=[
                    SimpleNamespace(stdout=command),SimpleNamespace(stdout="n/wrong/folder")]):
                with self.assertRaises(RuntimeError):
                    self.g.stop(1)
                self.assertTrue(all(call.args[1]==0 for call in sig.call_args_list))

    def test_reject_links_unknown_files_and_missing_metadata(self):
        link=self.one/"journal"
        outside=self.root/"outside"
        outside.mkdir()
        marker=outside/"keep"
        marker.write_text("保留")
        with patch("manage.os.kill",side_effect=ProcessLookupError):
            link.symlink_to(outside,target_is_directory=True)
            with self.assertRaises(RuntimeError):
                self.g.clean()
            link.unlink()
            self.assertEqual(marker.read_text(),"保留")
            unknown=self.one/"private"
            unknown.write_text("不属于集群")
            with self.assertRaises(RuntimeError):
                self.g.clean()
            self.assertTrue(unknown.is_file())
            unknown.unlink()
            link.mkdir()
            (link/"node.lock").touch()
            (self.one/"run.json").unlink()
            with self.assertRaises(RuntimeError):
                self.g.clean()
            manage.save(self.one/"run.json",self.meta)
            self.g.clean()
            self.assertFalse(self.g.home.exists())
            self.assertTrue(marker.exists())

    def test_initialized_member_never_reboots_empty(self):
        self.info["initialized"]=[1]
        with self.assertRaisesRegex(RuntimeError,"原有日志缺失"):
            self.g._launch(1,self.info)

    def test_paths_are_not_cluster_names(self):
        for name in ("", ".", "..", "../other", "/tmp", "a/b", "-x", "long"*10):
            with self.assertRaises(ValueError):
                manage.Cluster(name)

    def test_idempotent_side_effect(self):
        folder=self.root/"effects"
        self.assertTrue(record_once(folder,"任意/业务号","已收款"))
        self.assertFalse(record_once(folder,"任意/业务号","已收款"))
        self.assertEqual(1,len(list(folder.iterdir())))
        with self.assertRaises(ValueError):
            record_once(folder,"任意/业务号","已撤销")


if __name__=="__main__":
    unittest.main()
