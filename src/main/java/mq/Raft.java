package mq;

import java.io.IOException;
import java.util.*;
import java.util.function.LongSupplier;
import static mq.Json.map;

/**
 * 固定三成员的 Raft 内核。运行时由 Broker 串行调用，测试可逐个事件调度。
 * 此类不进行网络调用。所有持久状态写入完成后才允许调用者发出响应。
 */
final class Raft {
    enum Role { FOLLOWER, CANDIDATE, LEADER }
    static final long HEARTBEAT = 100, QUORUM_LOSS = 700;
    final int id;
    final Journal log;
    final Machine machine=new Machine();
    private final Random random;
    private final LongSupplier clock;
    private final Set<Integer> votes=new TreeSet<>();
    final int[] match=new int[4], next=new int[4];
    private final long[] sendAt=new long[4], contact=new long[4];
    private long readSerial, readAck;
    private final Map<Integer,Ticket> pending=new HashMap<>();
    Role role=Role.FOLLOWER;
    int leader;
    long deadline;
    long elections, promotions;
    boolean exhausted;

    static final class Ticket {
        final int index;
        final long term;
        Map<String,Object> result;
        Ticket(Entry e) { index=e.index; term=e.term; }
    }

    Raft(int id,Journal log,Random random,LongSupplier clock,long mono) {
        this.id=id; this.log=log; this.random=random; this.clock=clock;
        for (int i=1; i<=log.commit; i++) machine.apply(log.get(i));
        resetDeadline(mono);
    }

    private void resetDeadline(long mono) { deadline=mono+820+random.nextInt(560); }
    private void expedite() { Arrays.fill(sendAt,Long.MIN_VALUE); }
    private long timestamp() { return Math.max(log.lastTime(),clock.getAsLong()); }

    private void demote(long term,long mono) throws IOException {
        if (term>log.term) log.persist(term,0,log.commit);
        role=Role.FOLLOWER; leader=0; pending.clear(); votes.clear();
        resetDeadline(mono);
    }

    void tick(long mono) throws IOException {
        if (role!=Role.LEADER) {
            if (mono>=deadline) campaign(mono);
            return;
        }
        if (!recentMajority(mono)) {
            demote(log.term,mono);
            return;
        }
        // 即使没有客户端，租约过期也要写入一条确定的时钟指令。
        if (ready() && log.commit==log.last() && machine.nextAlarm<=timestamp() && !exhausted)
            appendInternal("tick");
    }

    boolean recentMajority(long mono) {
        for (int p=1;p<=3;p++) if (p!=id && contact[p]>=mono-QUORUM_LOSS) return true;
        return false;
    }

    private void campaign(long mono) throws IOException {
        log.persist(log.term+1,id,log.commit);
        elections++; role=Role.CANDIDATE; leader=0;
        votes.clear(); votes.add(id);
        Arrays.fill(contact,Long.MIN_VALUE); resetDeadline(mono); expedite();
    }

    private void promote() throws IOException {
        role=Role.LEADER; leader=id; promotions++;
        Arrays.fill(match,0); Arrays.fill(next,log.last()+1);
        match[id]=log.last(); readSerial=readAck=0;
        exhausted=false; appendInternal("noop"); expedite();
    }

    private void appendInternal(String op) throws IOException {
        if (!log.fits(1,128,true)) { exhausted=true; return; }
        append(new Entry(log.last()+1,log.term,timestamp(),map("op",op)));
    }

    private void append(Entry e) throws IOException {
        log.append(Collections.singletonList(e));
        match[id]=e.index; expedite();
    }
    boolean ready() { return role==Role.LEADER && log.commit>0 && log.termAt(log.commit)==log.term; }

    Ticket submit(Map<String,Object> command) throws IOException {
        if (!ready()) throw new IllegalStateException("主节点未就绪");
        if (!log.fits(1,0,false)) return null;
        Entry e=new Entry(log.last()+1,log.term,timestamp(),command);
        if (!log.fits(1,e.size(),false)) return null;
        append(e);
        Ticket ticket=new Ticket(e);
        pending.put(e.index,ticket);
        return ticket;
    }
    void forget(Ticket ticket) { pending.remove(ticket.index,ticket); }

    long beginRead() { expedite(); return ++readSerial; }
    boolean canRead(long fence,long term) { return ready() && term==log.term && readAck>=fence; }

    Rpc outbound(int peer,long mono) {
        if (peer==id || role==Role.FOLLOWER || mono<sendAt[peer]) return null;
        Rpc r;
        if (role==Role.CANDIDATE) {
            if (votes.contains(peer)) return null;
            r=new Rpc(true,id,log.term,log.last(),log.termAt(log.last()),0,Collections.emptyList());
            sendAt[peer]=mono+190;
        } else {
            int prev=next[peer]-1;
            List<Entry> batch=new ArrayList<>();
            for (int i=prev+1;i<=log.last() && batch.size()<Rpc.MAX_BATCH;i++) batch.add(log.get(i));
            r=new Rpc(false,id,log.term,prev,log.termAt(prev),log.commit,batch);
            r.fence=readSerial; sendAt[peer]=mono+HEARTBEAT;
        }
        r.sentAt=mono; return r;
    }

    Rpc.Reply receive(Rpc r,long mono) throws IOException {
        if (r.from==id) throw new IllegalArgumentException("不能给自身发送 RPC");
        if (r.term<log.term) return reject(log.last()+1);
        if (r.term>log.term) demote(r.term,mono);
        if (r.voting) {
            long lastTerm=log.termAt(log.last());
            boolean fresh=r.prevTerm>lastTerm || (r.prevTerm==lastTerm && r.prev>=log.last());
            if ((log.votedFor!=0 && log.votedFor!=r.from) || !fresh) return reject(log.last()+1);
            if (log.votedFor==0) log.persist(log.term,r.from,log.commit);
            resetDeadline(mono); return new Rpc.Reply(true,log.term,log.last()+1);
        }
        if (role!=Role.FOLLOWER) demote(r.term,mono);
        leader=r.from; resetDeadline(mono);
        if (r.prev>log.last()) return reject(log.last()+1);
        if (log.termAt(r.prev)!=r.prevTerm) {
            int first=r.prev;
            while (first>1 && log.termAt(first-1)==log.termAt(first)) first--;
            return reject(Math.max(1,first));
        }
        int common=0;
        for (Entry e : r.entries) {
            if (e.index>log.last()) break;
            if (e.term!=log.termAt(e.index)) {
                if (e.index<=log.commit) return reject(log.commit+1);
                log.truncate(e.index-1); break;
            }
            if (!e.same(log.get(e.index))) throw new IOException("同位置同任期的日志内容冲突");
            common++;
        }
        if (common<r.entries.size()) log.append(r.entries.subList(common,r.entries.size()));
        // 即使本地尾部更长，也只能提交本轮证明一致的部分。
        int safe=Math.min(r.commit,r.end());
        if (safe>log.commit) commitTo(safe);
        return new Rpc.Reply(true,log.term,r.end()+1);
    }

    private Rpc.Reply reject(int nextIndex) { return new Rpc.Reply(false,log.term,nextIndex); }

    void onReply(int peer,Rpc sent,Rpc.Reply reply,long mono) throws IOException {
        if (reply.term>log.term) { demote(reply.term,mono); return; }
        if (sent.term!=log.term || reply.term!=log.term || peer==id) return;
        if (sent.voting) {
            if (role==Role.CANDIDATE && reply.accepted) {
                votes.add(peer); contact[peer]=sent.sentAt;
                if (votes.size()>=2) promote();
            }
            return;
        }
        if (role!=Role.LEADER) return;
        if (!reply.accepted) {
            // 迟到的拒绝不能撤销已经匹配的前缀。
            if (sent.prev+1==next[peer]) {
                next[peer]=Math.max(match[peer]+1,Math.min(sent.prev,reply.next));
                sendAt[peer]=mono;
            }
            return;
        }
        if (reply.next!=sent.end()+1) return;
        contact[peer]=Math.max(contact[peer],sent.sentAt);
        match[peer]=Math.max(match[peer],sent.end());
        next[peer]=match[peer]+1;
        readAck=Math.max(readAck,sent.fence);
        if (next[peer]<=log.last()) sendAt[peer]=mono;
        // 三成员中本机已落盘，只需另一票。旧任期记录不可单靠计数提交。
        int n=match[peer];
        if (n>log.commit && log.termAt(n)==log.term) {
            commitTo(n); expedite();
        }
    }

    private void commitTo(int index) throws IOException {
        log.persist(log.term,log.votedFor,index);
        while (machine.applied<index) {
            Entry e=log.get(machine.applied+1);
            Map<String,Object> result=machine.apply(e);
            Ticket t=pending.remove(e.index);
            if (t!=null && t.term==e.term && role==Role.LEADER) t.result=result;
        }
    }
}
