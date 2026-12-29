package mq;

import org.junit.jupiter.api.Test;
import java.util.*;
import static mq.Json.*;
import static org.junit.jupiter.api.Assertions.*;

class ProtocolTest {
    @Test void malformedInput() {
        for (String body : Arrays.asList("","[]","{\"a\":3,\"a\":1}","{\"a\":1.0}","{\"x\":01}",
                "{\"x\":1e9}","{\"x\":9223372036854775808}","{\"x\":\"\\ud800\"}","{\"a\":1}tail",
                "{\"a\":true,}","{\"x\":[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]}"))
            assertThrows(IllegalArgumentException.class, () -> parse(body.getBytes()),body);
        assertThrows(IllegalArgumentException.class, () -> parse(new byte[]{(byte)0xff}));
        Map<String,Object> input=map("消息","🎏\n\"\\\t","integer",Long.MIN_VALUE,"ok",true);
        assertEquals(input,parse(bytes(input)));
    }

    @Test void strictSchema() {
        Map<String,Object> c=map("op","create","requestId","id","topic","topic","partitions",16);
        Protocol.command(c,false);
        c.put("partitions",17); assertThrows(IllegalArgumentException.class,() -> Protocol.command(c,false));
        c.put("partitions",1); c.put("admin",true);
        assertThrows(IllegalArgumentException.class,() -> Protocol.command(c,false));
        assertThrows(IllegalArgumentException.class,() -> Protocol.command(map("op","tick"),false));
        Map<String,Object> send=map("op","send","requestId","a","topic","t","key","a","businessId","x",
                "body",String.join("",Collections.nCopies(1366,"江")),"delayMs",0);
        assertThrows(IllegalArgumentException.class, () -> Protocol.command(send,false));
        send.put("body","船"); send.put("delayMs",-1);
        assertThrows(IllegalArgumentException.class, () -> Protocol.command(send,false));
        assertThrows(IllegalArgumentException.class, () -> Protocol.view(map("op","records","topic","t","after",0,"limit",101)));
    }
}
