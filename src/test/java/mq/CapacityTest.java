package mq;

import org.junit.jupiter.api.Test;
import java.util.*;
import static mq.Json.*;
import static org.junit.jupiter.api.Assertions.*;

/** 224 MiB 测试堆内，同时保留日志与状态机。多组大批量、全部三次超时。 */
class CapacityTest {
    private final Machine q=new Machine();
    private final Journal j=new Journal();
    private long clock=1000;

    private Map<String,Object> apply(Map<String,Object> cmd) throws Exception {
        if (!cmd.get("op").equals("tick")) {
            cmd.put("topic","t"); cmd.put("requestId","r"+(j.last()+1));
        }
        Entry e=new Entry(j.last()+1,1,clock,cmd);
        j.append(Collections.singletonList(e));
        return q.apply(e);
    }

    @Test void boundedBatchedReceiptsAndFaithfulReplay() throws Exception {
        j.persist(1,1,0);
        apply(map("op","create","partitions",1));
        int messages=6400;
        for (int i=0;i<messages;i++) {
            String body=String.join("",Collections.nCopies(3600,"a"))+i;
            apply(map("op","send","key","k","businessId","id"+i,"body",body,"delayMs",0));
        }
        String original=null; int first=0;
        for (int g=0;g<24;g++) {
            for (int window=0;window<messages/64;window++) {
                for (int attempt=1;attempt<=3;attempt++) {
                    for (int b=0;b<4;b++) {
                        Map<String,Object> r=apply(map("op","poll","group","g"+g,"member","m","limit",16));
                        List<?> items=(List<?>)r.get("messages");
                        assertEquals(16,items.size());
                        assertEquals(attempt,object(items.get(0)).get("attempt"));
                        if(original==null) { first=j.last(); original=stringify(r); }
                    }
                    clock+=Machine.VISIBILITY_MS+2*Machine.BACKOFF_MS+1;
                }
            }
            apply(map("op","tick"));
            Runtime rt=Runtime.getRuntime();
            if (rt.totalMemory()-rt.freeMemory()>170L*1024*1024) {
                System.gc();
                if (rt.totalMemory()-rt.freeMemory()>182L*1024*1024)
                    fail("长驻投递回执已超过 182 MiB，消费组数量 "+(g+1)+"，日志位置 "+j.last());
            }
        }
        clock++;
        Entry retry=new Entry(j.last()+1,2,clock,j.get(first).cmd);
        Map<String,Object> replay=q.apply(retry);
        assertEquals(true,replay.remove("duplicate"));
        assertEquals(original,stringify(replay),"延迟重发仍须返回原投递号、租约和当次尝试次数");
        assertTrue(j.fits(1,retry.size(),false));
        System.out.println("BOUNDARY entries="+j.last()+" bytes="+j.bytes+" messages="+messages+" deliveries="+messages*24*3);
    }
}
