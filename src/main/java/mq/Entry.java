package mq;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import static mq.Json.*;
import static mq.Protocol.*;

/** index 从 1 开始。固定字段顺序用于比较副本、请求参数与磁盘重放。 */
final class Entry {
    final int index;
    final long term, time;
    final Map<String,Object> cmd;
    final byte[] payload;

    Entry(int index, long term, long time, Map<String,Object> command) {
        if (index < 1 || index > Journal.MAX_ENTRIES || term < 1 || term > MAX_TERM
                || time < 0 || time > MAX_TIME) throw bad("日志头越界");
        command(command,true);
        this.index = index; this.term = term; this.time = time;
        cmd = Collections.unmodifiableMap(new TreeMap<>(command));
        payload = bytes(cmd);
        if (payload.length > Journal.MAX_PAYLOAD) throw bad("日志内容超限");
    }

    Map<String,Object> wire() { return map("index",index,"term",term,"time",time,"cmd",cmd); }
    static Entry from(Object raw) {
        Map<String,Object> m = object(raw);
        fields(m,"index term time cmd");
        return new Entry(integer(m,"index",1,Journal.MAX_ENTRIES), number(m,"term",1,MAX_TERM),
                number(m,"time",0,MAX_TIME), object(m.get("cmd")));
    }
    boolean same(Entry e) {
        return term == e.term && index == e.index && time == e.time && Arrays.equals(payload,e.payload);
    }
    int size() { return 44 + payload.length; }

    static String digest(byte[]... parts) {
        try {
            MessageDigest d = MessageDigest.getInstance("SHA-256");
            for (byte[] part : parts) d.update(part);
            return Base64.getEncoder().encodeToString(d.digest());
        } catch (NoSuchAlgorithmException impossible) { throw new AssertionError(impossible); }
    }
}
