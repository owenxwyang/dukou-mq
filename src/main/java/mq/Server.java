package mq;

import com.sun.net.httpserver.*;
import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import static mq.Json.*;
import static mq.Protocol.*;

/** 只监听回环地址，只暴露明确列出的路径，无文件浏览或通用代理。 */
final class Server {
    private final Config config;
    private final Broker broker;
    private final HttpServer http;
    private final Semaphore clients=new Semaphore(4);
    private final ExecutorService pool=new ThreadPoolExecutor(8,8,0,TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(32), new ThreadPoolExecutor.CallerRunsPolicy());

    Server(Config config,Broker broker) throws IOException {
        this.config=config; this.broker=broker;
        http=HttpServer.create(new InetSocketAddress("127.0.0.1",config.ports[config.id]),48);
        http.createContext("/",this::handle);
        http.setExecutor(pool);
    }
    void start() { http.start(); }
    void stop() { http.stop(0); pool.shutdownNow(); }

    static byte[] read(InputStream in,int limit) throws IOException {
        ByteArrayOutputStream out=new ByteArrayOutputStream();
        byte[] buf=new byte[4096];
        for (int n; (n=in.read(buf))!=-1;) {
            if (out.size()+n>limit) throw bad("请求或响应超出长度上限");
            out.write(buf,0,n);
        }
        return out.toByteArray();
    }

    private void handle(HttpExchange x) {
        try {
            try { route(x); }
            catch (IllegalArgumentException e) { json(x,400,error("BAD_REQUEST",e.getMessage())); }
        } catch (IOException ignored) {
            // 客户端可能在提交后断线。不能撤销提交，重试交给请求号去重。
        } finally { x.close(); }
    }

    private void route(HttpExchange x) throws IOException {
        String method=x.getRequestMethod(), path=x.getRequestURI().toString();
        Headers h=x.getRequestHeaders(), out=x.getResponseHeaders();
        String origin=h.getFirst("Origin");
        out.set("Cache-Control","no-store");
        out.set("X-Content-Type-Options","nosniff");
        out.set("Referrer-Policy","no-referrer");
        out.set("X-Frame-Options","DENY");
        StringBuilder csp=new StringBuilder("default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; connect-src 'self'");
        for (int p=1;p<=3;p++) csp.append(" http://").append(config.address(p));
        out.set("Content-Security-Policy",csp.toString());
        boolean internal=path.startsWith("/_");
        if (!config.address(config.id).equals(h.getFirst("Host")) || (origin!=null && (internal || !config.permitsOrigin(origin)))) {
            json(x,403,error("FORBIDDEN","只允许本地集群来源")); return;
        }
        String cluster=h.getFirst("X-Dukou-Cluster");
        if (cluster!=null && !cluster.equals(config.cluster.toString())) {
            json(x,409,error("WRONG_CLUSTER","本地端口所对应的集群已变化")); return;
        }
        if (origin!=null) {
            out.set("Access-Control-Allow-Origin",origin);
            out.set("Vary","Origin");
            out.set("Access-Control-Allow-Methods","GET, POST");
            out.set("Access-Control-Allow-Headers","Content-Type, X-Dukou-Client, X-Dukou-Cluster");
            out.set("Access-Control-Max-Age","300");
        }
        if ("OPTIONS".equals(method) && origin!=null) { x.sendResponseHeaders(204,-1); return; }
        if ("GET".equals(method)) {
            if (path.equals("/v1/status")) { json(x,200,broker.status()); return; }
            if (path.equals("/")) path="/index.html";
            if (Arrays.asList("/index.html","/guide.html","/ui.js","/style.css","/icon.svg").contains(path)) {
                try (InputStream resource=Server.class.getResourceAsStream("/web"+path)) {
                    if (resource!=null) {
                        String type=path.endsWith(".js")?"application/javascript":path.endsWith(".css")?"text/css":
                                path.endsWith(".svg")?"image/svg+xml":"text/html";
                        send(x,200,type,read(resource,512*1024)); return;
                    }
                }
            }
            json(x,404,error("NOT_FOUND","路径不存在")); return;
        }
        if (!"POST".equals(method)) { json(x,405,error("METHOD","请求方法不支持")); return; }
        String content=h.getFirst("Content-Type");
        if (content==null || !content.toLowerCase(Locale.ROOT).matches("application/json(\\s*;\\s*charset=utf-8)?"))
            throw bad("需要 application/json");
        if (internal) {
            boolean authorized=path.equals("/_raft/v1") && config.peerKey.equals(h.getFirst("X-Dukou-Peer"));
            boolean lab=path.equals("/_lab/v1") && !config.labKey.isEmpty() && config.labKey.equals(h.getFirst("X-Dukou-Lab"));
            if (!authorized && !lab) { json(x,403,error("FORBIDDEN","拒绝内部操作")); return; }
            Map<String,Object> req=parse(read(x.getRequestBody(),authorized?MAX_RPC:1024));
            Map<String,Object> reply=authorized?broker.rpc(Rpc.parse(req)):broker.lab(req);
            if (reply==null) json(x,503,error("UNAVAILABLE","链路不可用")); else json(x,200,reply);
            return;
        }
        if (!"1".equals(h.getFirst("X-Dukou-Client"))) throw bad("缺少协议版本 X-Dukou-Client");
        boolean view=path.equals("/v1/view");
        if (!view && !path.equals("/v1/command")) { json(x,404,error("NOT_FOUND","路径不存在")); return; }
        Map<String,Object> req=parse(read(x.getRequestBody(),MAX_CLIENT));
        if (view) view(req); else command(req,false);
        if (!view && broker.discardAck(req)) return;
        if (!clients.tryAcquire()) { json(x,503,error("BUSY","并发请求已满，请退避")); return; }
        Map<String,Object> reply;
        try { reply=broker.serve(req,view); } finally { clients.release(); }
        if (!view && broker.suppress(req,reply)) return;
        int status=200;
        if (!Boolean.TRUE.equals(reply.get("ok"))) {
            String code=(String)reply.get("code");
            status="CAPACITY".equals(code)?507:Arrays.asList("NO_QUORUM","UNAVAILABLE").contains(code)?503:409;
        }
        json(x,status,reply);
    }

    private static void json(HttpExchange x,int status,Object value) throws IOException {
        send(x,status,"application/json",bytes(value));
    }
    private static void send(HttpExchange x,int status,String type,byte[] data) throws IOException {
        x.getResponseHeaders().set("Content-Type",type+"; charset=utf-8");
        x.sendResponseHeaders(status,data.length);
        try (OutputStream out=x.getResponseBody()) { out.write(data); }
    }
}
