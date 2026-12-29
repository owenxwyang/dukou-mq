package mq;

import org.junit.jupiter.api.Test;
import java.util.*;
import static mq.Json.*;
import static org.junit.jupiter.api.Assertions.*;

class MachineTest {
    private final Machine q=new Machine();
    private int serial;
    private long clock=1000;
    private final List<Entry> history=new ArrayList<>();

    private Map<String,Object> run(String op, String key, Object... args) {
        Map<String,Object> cmd=map("op",op);
        if (!"tick".equals(op)) {
            cmd.put("requestId",key==null?"r"+(++serial):key); cmd.put("topic","t");
        }
        cmd.putAll(map(args));
        Entry e=new Entry(q.applied+1,1,clock,cmd);
        history.add(e);
        return q.apply(e);
    }
    private void init(int count) { run("create",null,"partitions",count); }
    private Map<String,Object> send(String id,int delay) {
        return run("send",id,"key","同一个键","businessId",id,"body","测试","delayMs",delay);
    }
    private Map<String,Object> member(String op,String group,String name,Object... extra) {
        Map<String,Object> m=map("group",group,"member",name);
        m.putAll(map(extra));
        List<Object> fields=new ArrayList<>();
        m.forEach((k,v) -> {fields.add(k);fields.add(v);});
        return run(op,null,fields.toArray());
    }
    private List<?> batch(String group,String member,int limit) {
        return (List<?>)member("poll",group,member,"limit",limit).get("messages");
    }
    private Map<String,Object> ack(String op,String member,Object msg) {
        return member(op,"g",member,"delivery",object(msg).get("delivery"));
    }
    private Map<String,Object> group() {
        return object(((List<?>)q.view(map("op","overview"),clock).get("groups")).get(0));
    }
    private Object cursor() { return object(((List<?>)group().get("partitions")).get(0)).get("cursor"); }
    private void tick(long ms) { clock+=ms; run("tick",null); }

    @Test void noOffsetLeapEvenIfFirstIsDelayedAndLaterTwoFinishOutOfOrder() {
        init(1); send("slow",200); send("b",0); send("c",0);
        List<?> batch=batch("g","a",8);
        assertEquals(2,batch.size());
        assertEquals(2,object(batch.get(1)).get("offset"));
        assertEquals(0,ack("ack","a",batch.get(1)).get("cursor"));
        assertEquals(0,ack("ack","a",batch.get(0)).get("cursor"));
        assertEquals(true,ack("ack","a",batch.get(1)).get("alreadyAcked"));
        assertEquals(1,group().get("lag"));
        tick(199); assertTrue(batch("g","a",8).isEmpty()); assertEquals(0,cursor());
        tick(1);
        Object slow=batch("g","a",1).get(0);
        assertEquals(3,ack("ack","a",slow).get("cursor"));
        assertEquals(0,group().get("lag"));
        assertEquals(3,batch("second","x",8).size());
    }

    @Test void expireAndFenceLateAck() {
        init(1); send("a",0);
        Object old=batch("g","a",1).get(0);
        assertEquals("STALE_DELIVERY",ack("ack","b",old).get("code"));
        tick(Machine.VISIBILITY_MS);
        assertEquals("STALE_DELIVERY",ack("ack","a",old).get("code"));
        assertTrue(batch("g","a",1).isEmpty());
        tick(Machine.BACKOFF_MS);
        Object again=batch("g","a",1).get(0);
        assertNotEquals(object(old).get("delivery"),object(again).get("delivery"));
        assertEquals(2,object(again).get("attempt"));
        assertEquals("STALE_DELIVERY",ack("ack","a",old).get("code"));
        ack("ack","a",again);
        tick(Machine.MEMBER_MS);
        assertTrue(((List<?>)group().get("members")).isEmpty());
        assertTrue(batch("g","b",1).isEmpty());
    }

    @Test void membershipGenerationAndLeaseExpiry() {
        init(4); send("a",0);
        Object old=batch("g","a",1).get(0);
        Map<String,Object> added=member("join","g","b");
        assertEquals(Arrays.asList(1,3),added.get("assigned"));
        assertEquals(Arrays.asList(0,2),member("join","g","a").get("assigned"));
        assertEquals("STALE_DELIVERY",ack("ack","a",old).get("code"));
        member("leave","g","b");
        assertEquals(Arrays.asList(0,1,2,3),member("join","g","a").get("assigned"));
        tick(4000); member("join","g","b");
        tick(Machine.MEMBER_MS-4000);
        Map<String,Object> survivor=member("join","g","b");
        assertEquals(Arrays.asList(0,1,2,3),survivor.get("assigned"));
        assertEquals(5,survivor.get("generation"));
    }

    @Test void threeAttemptsDeadAndScopedRedriveAfterReplay() {
        init(1); String original=(String)send("job",0).get("messageId");
        Object audit=batch("audit","a",1).get(0);
        member("ack","audit","a","delivery",object(audit).get("delivery"));
        for (int i=1; i<=3; i++) {
            Object m=batch("g","a",1).get(0);
            assertEquals(i,object(m).get("attempt"));
            assertEquals(i==3,ack("nack","a",m).get("dead"));
            if (i<3) {
                long wait=Machine.BACKOFF_MS<<(i-1);
                tick(wait-1); assertTrue(batch("g","a",1).isEmpty()); tick(1);
            }
        }
        Map<String,Object> query=map("op","dead","topic","t","group","g","after",0,"limit",10);
        assertEquals(1,((List<?>)q.view(query,clock).get("items")).size());
        Machine rebuilt=new Machine();
        for (Entry e : history) rebuilt.apply(Entry.from(parse(bytes(e.wire()))));
        assertEquals(q.prefixHash,rebuilt.prefixHash);
        assertEquals(stringify(q.view(query,clock)),stringify(rebuilt.view(query,clock)));
        assertTrue(batch("g","a",1).isEmpty());
        Map<String,Object> copy=run("redrive",null,"group","g","messageId",original);
        assertEquals(1,copy.get("offset"));
        assertEquals("NOT_DEAD",run("redrive",null,"group","g","messageId",original).get("code"));
        assertTrue(batch("audit","a",1).isEmpty());
        Object redriven=batch("g","a",1).get(0);
        assertEquals(1,object(redriven).get("attempt"));
        assertEquals(original,object(redriven).get("source"));
        assertEquals(2,ack("ack","a",redriven).get("cursor"));
        assertTrue(((List<?>)q.view(query,clock).get("items")).isEmpty());
    }

    @Test void requestDedupAcrossReplayAndConflict() {
        init(5); Map<String,Object> first=send("aa",10);
        tick(200);
        Map<String,Object> dup=send("aa",10);
        assertEquals(first.get("messageId"),dup.get("messageId"));
        assertEquals(first.get("availableAt"),dup.get("availableAt"));
        assertEquals(true,dup.get("duplicate"));
        assertEquals("ID_CONFLICT",send("aa",11).get("code"));
        Map<String,Object> second=send("bb",0);
        assertEquals(first.get("partition"),second.get("partition"));
        assertEquals(1,second.get("offset"));
        Map<String,Object> query=map("op","records","topic","t","after",0,"limit",1);
        Map<String,Object> page=q.view(query,clock);
        assertEquals(true,page.get("more"));
        query.put("after",page.get("after"));
        assertEquals(false,q.view(query,clock).get("more"));
        Machine reborn=new Machine();
        for (Entry e : history) reborn.apply(e);
        Map<String,Object> retry=reborn.apply(new Entry(history.size()+1,2,clock,history.get(1).cmd));
        assertEquals(true,retry.get("duplicate"));
    }

    @Test void pollReceiptDoesNotLeaseTwice() {
        init(1); send("a",0); send("b",0);
        Map<String,Object> first=run("poll","same","group","g","member","a","limit",1);
        Map<String,Object> dup=run("poll","same","group","g","member","a","limit",1);
        assertEquals(first.get("messages"),dup.get("messages"));
        assertEquals(1,group().get("inflight"));
        assertEquals(1,batch("g","a",2).size());
    }

    @Test void resourceLimits() {
        init(1);
        for (int i=0;i<Machine.GROUP_CAP;i++) member("join","g"+i,"a");
        assertEquals("CAPACITY",member("join","extra","a").get("code"));
        for (int i=0;i<Machine.MESSAGE_CAP;i++) assertEquals(true,send("id"+i,0).get("ok"));
        assertEquals("CAPACITY",send("overflow",0).get("code"));
        assertEquals(true,send("id0",0).get("duplicate"));
    }
}
