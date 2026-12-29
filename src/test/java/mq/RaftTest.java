package mq;

import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import static mq.Json.*;
import static org.junit.jupiter.api.Assertions.*;

class RaftTest {
    private final AtomicLong wall = new AtomicLong(100);
    private Raft node(int id,Journal j) { return new Raft(id,j,new Random(id),wall::get,0); }
    private Rpc vote(int id,long term,int end,long endTerm) {
        return new Rpc(true,id,term,end,endTerm,0,Collections.emptyList());
    }
    private Entry noop(int i,long term) { return new Entry(i,term,100,map("op","noop")); }
    private Rpc append(long term,int prev,long prevTerm,int commit,Entry... entries) {
        return new Rpc(false,2,term,prev,prevTerm,commit,Arrays.asList(entries));
    }

    private void link(Raft from,Raft to,long t) throws Exception {
        Rpc r=from.outbound(to.id,t);
        assertNotNull(r);
        Rpc.Reply reply=to.receive(Rpc.parse(parse(bytes(r.wire()))),t+1);
        from.onReply(to.id,r,Rpc.Reply.parse(parse(bytes(reply.wire()))),t+2);
    }

    @Test void staleVotesAndOutdatedLogNeverWin() throws Exception {
        Journal j=new Journal();
        j.persist(3,0,0); j.append(Arrays.asList(noop(1,2),noop(2,2)));
        Raft f=node(1,j);
        assertFalse(f.receive(vote(2,2,3,2),10).accepted);
        assertFalse(f.receive(vote(2,4,10,1),11).accepted);
        assertEquals(4,j.term); assertEquals(0,j.votedFor);
        assertFalse(f.receive(vote(2,4,1,2),12).accepted);
        assertTrue(f.receive(vote(3,4,2,2),13).accepted);
        assertTrue(f.receive(vote(3,4,2,2),14).accepted);
        assertFalse(node(1,j).receive(vote(2,4,4,3),15).accepted);
        assertTrue(f.receive(vote(2,5,1,3),16).accepted);
        f.tick(f.deadline+1);
        assertEquals(Raft.Role.CANDIDATE,f.role);
        Rpc v=f.outbound(2,3000);
        f.onReply(2,v,new Rpc.Reply(true,5,1),3010);
        assertEquals(Raft.Role.CANDIDATE,f.role);
        f.onReply(2,v,new Rpc.Reply(false,7,1),3020);
        assertEquals(Raft.Role.FOLLOWER,f.role);
        assertEquals(7,j.term); assertEquals(0,j.votedFor);
    }

    @Test void mismatchRollbackAndProtectCommittedPrefix() throws Exception {
        Journal j=new Journal(); j.persist(3,0,0);
        j.append(Arrays.asList(noop(1,1),noop(2,2),noop(3,2))); j.persist(3,0,1);
        Raft f=node(1,j);
        Rpc.Reply nack=f.receive(append(3,3,3,3),1);
        assertFalse(nack.accepted); assertEquals(2,nack.next);
        assertTrue(f.receive(append(3,1,1,3),2).accepted);
        assertEquals(1,j.commit,"心跳不能提交未对齐的本地尾巴");
        assertTrue(f.receive(append(3,1,1,2,noop(2,3)),3).accepted);
        assertEquals(2,j.last()); assertEquals(3,j.termAt(2)); assertEquals(2,j.commit);
        assertFalse(f.receive(append(4,1,1,1,noop(2,4)),4).accepted);
        assertEquals(3,j.termAt(2));
        assertFalse(f.receive(append(3,2,3,2),5).accepted);
    }

    @Test void currentTermOnlyAndConflictBacktracking() throws Exception {
        Journal j=new Journal();
        j.persist(3,0,0);
        for (int i=1;i<=12;i++) j.append(Collections.singletonList(noop(i,2)));
        Raft a=node(1,j), b=node(2,new Journal());
        a.tick(1500); link(a,b,1510);
        assertEquals(Raft.Role.LEADER,a.role);
        assertFalse(a.ready()); assertEquals(13,j.last());
        link(a,b,1520);
        assertEquals(1,a.next[2]);
        link(a,b,1530);
        assertEquals(8,a.match[2]); assertEquals(0,j.commit,"旧任期已复制过半仍不能直接提交");
        link(a,b,1540);
        assertEquals(13,j.commit); assertTrue(a.ready());
        link(a,b,1550);
        assertEquals(13,b.log.commit);
        assertEquals(a.machine.prefixHash,b.machine.prefixHash);
    }

    @Test void lostMajorityReadBarrierAndNewTermDemotion() throws Exception {
        Raft a=node(1,new Journal()), b=node(2,new Journal());
        a.tick(1500); link(a,b,1510); link(a,b,1520);
        Rpc early=a.outbound(2,1530);
        long fence=a.beginRead();
        a.onReply(2,early,b.receive(early,1531),1532);
        assertFalse(a.canRead(fence,a.log.term));
        link(a,b,1540);
        assertTrue(a.canRead(fence,a.log.term));
        wall.set(50);
        Raft.Ticket t=a.submit(map("op","create","topic","t","partitions",1,"requestId","req"));
        assertEquals(100,a.log.lastTime());
        assertNull(t.result); assertEquals(1,a.machine.applied);
        a.tick(1540+Raft.QUORUM_LOSS+1);
        assertEquals(Raft.Role.FOLLOWER,a.role);
        assertFalse(a.canRead(fence,a.log.term)); assertNull(t.result);
    }

    @Test void sameIndexAndTermCannotHidePayloadDamage() throws Exception {
        Journal j=new Journal(); j.persist(1,2,0); j.append(Collections.singletonList(noop(1,1)));
        Raft f=node(1,j);
        Entry conflict=new Entry(1,1,100,map("op","tick"));
        assertThrows(java.io.IOException.class,() -> f.receive(append(1,0,0,0,conflict),1));
        assertTrue(j.get(1).same(noop(1,1)));
    }

    @Test void sizeRefusalStillAllowsInternalEntry() throws Exception {
        Raft a=node(1,new Journal()), b=node(2,new Journal());
        a.tick(1500); link(a,b,1510); link(a,b,1520);
        a.log.bytes=Journal.MAX_BYTES-128L*128;
        assertNull(a.submit(map("op","create","topic","t","partitions",1,"requestId","a")));
        assertTrue(a.log.fits(1,128,true));
    }
}
