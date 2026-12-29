package mq;

import java.io.*;
import java.nio.file.*;
import java.util.*;

/** 固定回环地址。端口来自本机启动清单，任何请求都不能修改成员。 */
final class Config {
    final int id;
    final int[] ports = new int[4];
    final String peerKey, labKey, instance;
    final UUID cluster;
    final long seed;

    Config() throws IOException {
        Properties p=new Properties();
        Path cfg=Paths.get("broker.properties");
        if (!Files.isRegularFile(cfg,LinkOption.NOFOLLOW_LINKS) || Files.size(cfg)>2048)
            throw new IOException("缺少本地启动清单，请使用 start.sh");
        try (InputStream in=Files.newInputStream(cfg)) { p.load(in); }
        id=Integer.parseInt(p.getProperty("id"));
        cluster=UUID.fromString(p.getProperty("cluster"));
        peerKey=p.getProperty("peerKey","");
        labKey=p.getProperty("labKey","");
        seed=Long.parseLong(p.getProperty("seed","0"));
        instance=System.getProperty("dukou.run","");
        if (id<1 || id>3 || !instance.matches("[a-f0-9]{32}") || !instance.equals(p.getProperty("instance"))
                || !peerKey.matches("[a-f0-9]{64}") || (!labKey.isEmpty() && !labKey.matches("[a-f0-9]{64}")))
            throw new IOException("本地启动标记错误");
        Set<Integer> seen=new HashSet<>();
        for (int i=1;i<=3;i++) {
            int port=Integer.parseInt(p.getProperty("port"+i));
            if (port<1024 || port>65535 || !seen.add(port)) throw new IOException("端口错误");
            ports[i]=port;
        }
    }
    String address(int node) { return "127.0.0.1:"+ports[node]; }
    boolean permitsOrigin(String origin) {
        for (int i=1;i<=3;i++) if (("http://"+address(i)).equals(origin)) return true;
        return false;
    }
}
