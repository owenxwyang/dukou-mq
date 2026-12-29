package mq;

import java.util.*;
import java.util.regex.Pattern;
import static java.nio.charset.StandardCharsets.UTF_8;
import static mq.Json.*;

/** 写入前和重放时共用同一份 v1 校验。协议中的所有时间量均为毫秒。 */
final class Protocol {
    static final int MAX_BODY = 4096, MAX_CLIENT = 32768, MAX_RPC = 384 * 1024;
    static final long MAX_TERM = 1L << 52, MAX_TIME = 1L << 51;
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.-]{0,47}");
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.:-]{0,95}");

    static void fields(Map<String,Object> m, String list) {
        String[] names = list.split(" ");
        for (String name : names) if (!m.containsKey(name)) throw bad("缺少字段 " + name);
        if (m.size() != names.length) throw bad("存在未知字段");
    }
    static long number(Map<String,Object> m, String k, long min, long max) {
        Object v = m.get(k);
        if (!(v instanceof Long || v instanceof Integer)) throw bad(k + " 必须是整数");
        long n = ((Number)v).longValue();
        if (n < min || n > max) throw bad(k + " 范围为 " + min + " 到 " + max);
        return n;
    }
    static int integer(Map<String,Object> m, String k, int min, int max) {
        return (int)number(m,k,min,max);
    }
    static String text(Map<String,Object> m, String k) {
        if (!(m.get(k) instanceof String)) throw bad(k + " 必须是字符串");
        return (String)m.get(k);
    }
    static boolean bool(Map<String,Object> m, String k) {
        if (!(m.get(k) instanceof Boolean)) throw bad(k + " 必须是布尔值");
        return (Boolean)m.get(k);
    }
    private static void bounded(Map<String,Object> m, String k, int size) {
        int length = text(m,k).getBytes(UTF_8).length;
        if (length == 0 || length > size) throw bad(k + " 限 1 至 " + size + " 个 UTF-8 字节");
    }
    private static void names(Map<String,Object> m) {
        for (String k : Arrays.asList("topic","group","member")) {
            if (m.containsKey(k) && !NAME.matcher(text(m,k)).matches())
                throw bad(k + " 限 1 至 48 位字母、数字、点、横线或下划线，首位为字母或数字");
        }
    }

    static void command(Map<String,Object> m, boolean internal) {
        String op = text(m,"op");
        if (internal && (op.equals("noop") || op.equals("tick"))) { fields(m,"op"); return; }
        String base = "op requestId topic ";
        switch (op) {
            case "create":
                fields(m,base+"partitions"); integer(m,"partitions",1,16); break;
            case "send":
                fields(m,base+"key businessId body delayMs");
                bounded(m,"key",128); bounded(m,"businessId",128); bounded(m,"body",MAX_BODY);
                number(m,"delayMs",0,86400000); break;
            case "poll":
                fields(m,base+"group member limit"); integer(m,"limit",1,16); break;
            case "join": case "leave":
                fields(m,base+"group member"); break;
            case "ack": case "nack":
                fields(m,base+"group member delivery");
                if (!text(m,"delivery").matches("d[1-9][0-9]{0,8}-[0-9]{1,2}")) throw bad("投递号格式错误");
                break;
            case "redrive":
                fields(m,base+"group messageId");
                if (!text(m,"messageId").matches("m[1-9][0-9]{0,8}")) throw bad("消息号格式错误");
                break;
            default: throw bad("未知写操作");
        }
        names(m);
        if (!ID.matcher(text(m,"requestId")).matches()) throw bad("requestId 格式错误，最长 96 位");
    }

    static void view(Map<String,Object> m) {
        switch (text(m,"op")) {
            case "overview": fields(m,"op"); break;
            case "records": fields(m,"op topic after limit"); break;
            case "dead": fields(m,"op topic group after limit"); break;
            default: throw bad("未知查询");
        }
        names(m);
        if (m.containsKey("after")) {
            integer(m,"after",0,Journal.MAX_ENTRIES);
            integer(m,"limit",1,100);
        }
    }

    static Map<String,Object> error(String code, String message) {
        return map("ok",false,"code",code,"error",message);
    }
}
