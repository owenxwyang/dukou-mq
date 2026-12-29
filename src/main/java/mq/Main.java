package mq;

import java.io.IOException;
import java.nio.file.Paths;

public final class Main {
    public static void main(String[] args) {
        // 实验离线校验只接受当前工作目录中已存在的 journal。调用者务必先做副本。
        if (args.length==3 && "check-copy".equals(args[0])) {
            try {
                if (!java.nio.file.Files.isDirectory(Paths.get("journal"))) throw new IOException("缺少日志副本");
                try (DiskJournal j=new DiskJournal(Paths.get("journal"),Integer.parseInt(args[1]),java.util.UUID.fromString(args[2]))) {
                    Machine q=new Machine();
                    for (int i=1;i<=j.commit;i++) q.apply(j.get(i));
                    System.out.println(Json.stringify(Json.map("ok",true,"commit",j.commit,"last",j.last(),
                            "prefixHash",q.prefixHash,"recovery",j.recovery)));
                }
            } catch (Exception e) {
                System.out.println(Json.stringify(Json.map("ok",false,"error",e.getMessage())));
                System.exit(2);
            }
            return;
        }
        if (args.length!=1 || !"broker".equals(args[0])) {
            System.out.println("渡口 MQ 1.0 · 请在解压目录执行 sh start.sh 或 sh demo.sh，使用 python3 mq.py --help 查看命令。");
            return;
        }
        System.setProperty("sun.net.httpserver.nodelay","true");
        System.setProperty("sun.net.httpserver.maxReqTime","5");
        System.setProperty("sun.net.httpserver.maxRspTime","8");
        System.setProperty("sun.net.httpserver.timerMillis","1000");
        System.setProperty("sun.net.httpserver.idleInterval","10");
        System.setProperty("jdk.httpserver.maxConnections","72");
        try {
            Config config=new Config();
            DiskJournal journal=new DiskJournal(Paths.get("journal"),config.id,config.cluster);
            Broker broker=new Broker(config,journal);
            Server server=new Server(config,broker);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                server.stop();
                try { broker.close(); } catch (IOException e) { e.printStackTrace(); }
            },"dukou-stop"));
            server.start(); broker.start();
            System.out.println("节点 "+config.id+" 就绪 http://"+config.address(config.id)+"  "+journal.recovery);
        } catch (Exception e) {
            System.err.println("启动失败，未提供服务。请保留原件检查日志、端口和目录。");
            e.printStackTrace();
            System.exit(2);
        }
    }
}
