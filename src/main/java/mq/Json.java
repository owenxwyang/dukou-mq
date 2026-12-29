package mq;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.*;
import static java.nio.charset.StandardCharsets.UTF_8;

/** 只实现协议需要的 JSON 子集。重复键和非整数一律拒绝，避免各端歧义。 */
final class Json {
    private final String s;
    private int p;

    private Json(String s) { this.s = s; }

    static Map<String,Object> map(Object... pairs) {
        Map<String,Object> m = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) m.put((String)pairs[i], pairs[i+1]);
        return m;
    }

    @SuppressWarnings("unchecked")
    static Map<String,Object> object(Object value) {
        if (!(value instanceof Map)) throw bad("应为 JSON 对象");
        return (Map<String,Object>)value;
    }

    static Map<String,Object> parse(byte[] raw) {
        try {
            Json j = new Json(UTF_8.newDecoder().decode(ByteBuffer.wrap(raw)).toString());
            Object v = j.value(0);
            j.space();
            if (j.p != j.s.length()) throw bad("JSON 末尾多余内容");
            return object(v);
        } catch (CharacterCodingException e) {
            throw bad("非法 UTF-8");
        }
    }

    static IllegalArgumentException bad(String msg) { return new IllegalArgumentException(msg); }

    static byte[] bytes(Object value) { return stringify(value).getBytes(UTF_8); }

    static String stringify(Object value) {
        StringBuilder out = new StringBuilder();
        write(out, value);
        return out.toString();
    }

    private static void write(StringBuilder out, Object v) {
        if (v == null || v instanceof Number || v instanceof Boolean) out.append(v);
        else if (v instanceof String) {
            String a = (String)v;
            out.append('"');
            for (int i = 0; i < a.length(); i++) {
                char c = a.charAt(i);
                if (c == '"' || c == '\\') out.append('\\').append(c);
                else if (c < 32) out.append("\\u00").append(Character.forDigit(c >> 4,16)).append(Character.forDigit(c & 15,16));
                else out.append(c);
            }
            out.append('"');
        } else if (v instanceof Map) {
            out.append('{');
            boolean first = true;
            for (Map.Entry<?,?> e : ((Map<?,?>)v).entrySet()) {
                if (!first) out.append(',');
                first = false;
                write(out, e.getKey()); out.append(':'); write(out, e.getValue());
            }
            out.append('}');
        } else if (v instanceof Iterable) {
            out.append('[');
            boolean first = true;
            for (Object e : (Iterable<?>)v) {
                if (!first) out.append(',');
                first = false; write(out,e);
            }
            out.append(']');
        } else throw bad("无法序列化");
    }

    private void space() {
        while (p < s.length() && " \r\n\t".indexOf(s.charAt(p)) >= 0) p++;
    }
    private boolean take(char c) {
        if (p < s.length() && s.charAt(p) == c) { p++; return true; }
        return false;
    }
    private void need(char c) { if (!take(c)) throw bad("JSON 格式有误"); }

    private Object value(int depth) {
        if (depth > 12) throw bad("JSON 嵌套过深");
        space();
        if (take('{')) {
            Map<String,Object> m = map();
            space();
            if (take('}')) return m;
            do {
                space(); String k = string();
                if (m.containsKey(k)) throw bad("JSON 字段重复");
                space(); need(':');
                m.put(k, value(depth+1)); space();
            } while (take(','));
            need('}'); return m;
        }
        if (take('[')) {
            List<Object> a = new ArrayList<>();
            space(); if (take(']')) return a;
            do { a.add(value(depth+1)); space(); } while (take(','));
            need(']'); return a;
        }
        if (p < s.length() && s.charAt(p) == '"') return string();
        if (s.startsWith("true",p)) { p+=4; return true; }
        if (s.startsWith("false",p)) { p+=5; return false; }
        if (s.startsWith("null",p)) { p+=4; return null; }
        int start = p; take('-');
        if (!take('0')) {
            int digits = p;
            while (p < s.length() && s.charAt(p)>='0' && s.charAt(p)<='9') p++;
            if (p == digits) throw bad("仅支持十进制整数");
        }
        try { return Long.parseLong(s.substring(start,p)); }
        catch (NumberFormatException e) { throw bad("整数超出范围"); }
    }

    private String string() {
        need('"');
        StringBuilder a = new StringBuilder();
        while (p < s.length()) {
            char c = s.charAt(p++);
            if (c == '"') {
                for (int i=0; i<a.length(); i++) {
                    char x = a.charAt(i);
                    if (Character.isHighSurrogate(x)) {
                        if (++i >= a.length() || !Character.isLowSurrogate(a.charAt(i))) throw bad("非法 Unicode");
                    } else if (Character.isLowSurrogate(x)) throw bad("非法 Unicode");
                }
                return a.toString();
            }
            if (c < 32) throw bad("未转义的控制字符");
            if (c == '\\') {
                if (p == s.length()) throw bad("不完整转义");
                char e = s.charAt(p++);
                int n = "\"\\/bfnrt".indexOf(e);
                if (n >= 0) c = "\"\\/\b\f\n\r\t".charAt(n);
                else if (e == 'u') {
                    int x = 0;
                    for (int j=0; j<4; j++) {
                        if (p == s.length()) throw bad("不完整 Unicode");
                        char d = s.charAt(p++);
                        int hex = Character.digit(d,16);
                        if (d>127 || hex<0) throw bad("非法 Unicode");
                        x = x*16+hex;
                    }
                    c = (char)x;
                } else throw bad("非法转义");
            }
            a.append(c);
        }
        throw bad("字符串未结束");
    }
}
