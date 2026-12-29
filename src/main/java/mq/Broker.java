package mq;

import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import static mq.Json.*;
import static mq.Protocol.*;

/** 锁只保护本节点状态。网络请求和客户端等待都释放锁，不跨节点持锁。 */
final class Broker implements AutoCloseable {
    private final Config config;
    private final Raft raft;
    private final Journal log;
    private final long started=mono();
    private final ScheduledExecutorService timer=Executors.newSingleThreadScheduledExecutor();
    private final ExecutorService senders=Executors.newFixedThreadPool(2);
    private final boolean[] busy=new boolean[4];
    private boolean closed, isolated;
    private String fault="", dropId="", discardId="", holdId="", hit="";
    private long rpcSent, rpcErrors, writes, reads;
    private long switchGeneration;
    static long mono() { return System.nanoTime()/1000000L; }

    Broker(Config config,Journal log) {
        this.config=config; this.log=log;
        this.raft=new Raft(config.id,log,config.labKey.isEmpty()?new Random():new Random(config.seed),System::currentTimeMillis,mono());
    }
    void start() { timer.scheduleWithFixedDelay(this::tick,0,15,TimeUnit.MILLISECONDS); }

    private synchronized void tick() {
        if (closed || !fault.isEmpty()) return;
        try {
            raft.tick(mono());
            dispatch();
            notifyAll();
        } catch (Exception e) { quarantine(e); }
    }

    private void dispatch() {
        if (closed || isolated || !fault.isEmpty()) return;
        for (int i=1; i<=3; i++) {
            if (busy[i] || i==config.id) continue;
            int peer=i;
            Rpc call=raft.outbound(peer,mono());
            if (call==null) continue;
            long generation=switchGeneration;
            busy[i]=true; rpcSent++;
            senders.execute(() -> transmit(peer,call,generation));
        }
    }

    private void transmit(int peer,Rpc call,long generation) {
        Rpc.Reply reply=null;
        try {
            URL url=new URL("http://"+config.address(peer)+"/_raft/v1");
            HttpURLConnection conn=(HttpURLConnection)url.openConnection(Proxy.NO_PROXY);
            conn.setInstanceFollowRedirects(false);
            conn.setRequestMethod("POST");
            conn.setConnectTimeout(180); conn.setReadTimeout(460);
            conn.setRequestProperty("X-Dukou-Peer",config.peerKey);
            conn.setRequestProperty("Content-Type","application/json");
            conn.setDoOutput(true);
            byte[] body=bytes(call.wire());
            conn.setFixedLengthStreamingMode(body.length);
            try (OutputStream out=conn.getOutputStream()) { out.write(body); }
            if (conn.getResponseCode()==200) {
                try (InputStream in=conn.getInputStream()) {
                    reply=Rpc.Reply.parse(parse(Server.read(in,2048)));
                }
            } else conn.disconnect();
        } catch (IOException | IllegalArgumentException ignored) {
            // 丢包或对端尚未就绪。下一次心跳会重试，不能把异常当成复制成功。
        }
        synchronized (this) {
            busy[peer]=false;
            if (closed || isolated || !fault.isEmpty() || generation!=switchGeneration) return;
            if (reply==null) { rpcErrors++; return; }
            try {
                raft.onReply(peer,call,reply,mono());
                dispatch();
                notifyAll();
            } catch (Exception e) { quarantine(e); }
        }
    }

    private void quarantine(Exception cause) {
        fault="存储或状态异常，节点已隔离";
        System.err.println(fault);
        cause.printStackTrace(System.err);
        notifyAll();
    }

    synchronized Map<String,Object> rpc(Rpc call) {
        if (isolated || closed || !fault.isEmpty()) return null;
        if (call.from==config.id) throw bad("非法来源");
        try {
            Rpc.Reply reply=raft.receive(call,mono());
            notifyAll();
            return reply.wire();
        } catch (Exception e) { quarantine(e); return null; }
    }

    private Map<String,Object> refuse(String code,String message) {
        Map<String,Object> m=error(code,message);
        m.put("leader",raft.leader); m.put("term",log.term);
        return m;
    }

    synchronized Map<String,Object> serve(Map<String,Object> req,boolean view) {
        if (closed || !fault.isEmpty()) return refuse("UNAVAILABLE","本节点已停止或被隔离");
        if (raft.role!=Raft.Role.LEADER) return refuse("NOT_LEADER","本节点不是主节点，正在寻找主节点");
        if (raft.exhausted && !raft.ready()) return refuse("CAPACITY","物理日志已满，无法提交新任期记录");
        if (!raft.ready() || !raft.recentMajority(mono())) return refuse("NO_QUORUM","本任期尚未获得多数派确认");
        long term=log.term, deadline=mono()+1600;
        Raft.Ticket ticket=null;
        try {
            long fence=0;
            if (view) { reads++; fence=raft.beginRead(); }
            else {
                writes++;
                ticket=raft.submit(req);
                if (ticket==null) return refuse("CAPACITY","WAL 达到容量上限，请保留数据并创建新集群");
            }
            dispatch();
            while (!closed && fault.isEmpty() && raft.role==Raft.Role.LEADER && log.term==term) {
                if (view?raft.canRead(fence,term):ticket.result!=null) {
                    Map<String,Object> out=view?raft.machine.view(req,System.currentTimeMillis()):new LinkedHashMap<>(ticket.result);
                    out.put("leader",config.id); out.put("term",term);
                    out.put("commitIndex",log.commit); out.put("consistency","quorum");
                    if (!view) out.put("index",ticket.index);
                    return out;
                }
                long left=deadline-mono();
                if (left<=0) break;
                wait(left);
            }
            return refuse("NO_QUORUM","未获得多数派确认，写结果未知，重试须复用请求号");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return refuse("UNAVAILABLE","服务正在停止");
        } catch (IOException | RuntimeException e) {
            quarantine(e); return refuse("UNAVAILABLE",fault);
        } finally { if (ticket!=null) raft.forget(ticket); }
    }

    synchronized Map<String,Object> status() {
        List<Integer> ports=new ArrayList<>(), matches=new ArrayList<>();
        for (int p=1;p<=3;p++) { ports.add(config.ports[p]); matches.add(raft.match[p]); }
        return map("ok",fault.isEmpty(),"node",config.id,"ports",ports,"cluster",config.cluster.toString(),
                "instance",config.instance,"role",fault.isEmpty()?raft.role.name():"QUARANTINED",
                "leader",raft.leader,"term",log.term,"votedFor",log.votedFor,"lastIndex",log.last(),
                "commitIndex",log.commit,"applied",raft.machine.applied,"prefixHash",raft.machine.prefixHash,
                "matches",raft.role==Raft.Role.LEADER?matches:Collections.emptyList(),
                "ready",fault.isEmpty() && raft.ready() && raft.recentMajority(mono()),
                "consistency","local","error",fault,"recovery",log.recovery,"walBytes",log.bytes,
                "walMaxBytes",Journal.MAX_BYTES,"maxEntries",Journal.MAX_ENTRIES,
                "rpcSent",rpcSent,"rpcErrors",rpcErrors,"writes",writes,"reads",reads,
                "elections",raft.elections,"promotions",raft.promotions,"uptimeMs",mono()-started,
                "time",System.currentTimeMillis());
    }

    /** 实验专用链路开关、回复丢失和提交后暂停。只接受启动时配置的实验密钥。 */
    synchronized Map<String,Object> lab(Map<String,Object> req) {
        switch (text(req,"op")) {
            case "isolate":
                fields(req,"op enabled");
                isolated=bool(req,"enabled"); switchGeneration++;
                if (!isolated) dispatch();
                break;
            case "drop": case "hold": case "discardAck":
                fields(req,"op requestId");
                String id=text(req,"requestId");
                if (id.isEmpty() || id.length()>96) throw bad("请求号长度错误");
                if (req.get("op").equals("drop")) dropId=id;
                else if (req.get("op").equals("discardAck")) discardId=id;
                else holdId=id;
                hit=""; break;
            case "probe": fields(req,"op"); break;
            default: throw bad("未知实验动作");
        }
        return map("ok",true,"isolated",isolated,"hit",hit);
    }

    synchronized boolean discardAck(Map<String,Object> req) {
        if (!config.labKey.isEmpty() && "ack".equals(req.get("op")) && discardId.equals(req.get("requestId"))) {
            hit=discardId; discardId=""; return true;
        }
        return false;
    }

    synchronized boolean suppress(Map<String,Object> req,Map<String,Object> out) {
        if (config.labKey.isEmpty() || !Boolean.TRUE.equals(out.get("ok"))) return false;
        Object id=req.get("requestId");
        if (dropId.equals(id)) { hit=dropId; dropId=""; return true; }
        if (holdId.equals(id)) {
            hit=holdId; holdId="";
            long end=mono()+5000;
            while (!closed && mono()<end) {
                try { wait(Math.max(1,end-mono())); }
                catch (InterruptedException ignored) { Thread.currentThread().interrupt(); break; }
            }
            return true;
        }
        return false;
    }

    @Override public synchronized void close() throws IOException {
        closed=true; notifyAll(); timer.shutdownNow(); senders.shutdownNow(); log.close();
    }
}
