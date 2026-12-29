package mq;

import java.util.*;
import static mq.Json.*;
import static mq.Protocol.*;

/** 两类节点间消息。sentAt 与 fence 仅用于本地匹配响应，不信任对方的时钟。 */
final class Rpc {
    static final int MAX_BATCH = 8;
    final int from, prev, commit;
    final long term, prevTerm;
    final boolean voting;
    final List<Entry> entries;
    long sentAt, fence;

    Rpc(boolean voting,int from,long term,int prev,long prevTerm,int commit,List<Entry> entries) {
        this.voting=voting; this.from=from; this.term=term; this.prev=prev;
        this.prevTerm=prevTerm; this.commit=commit; this.entries=entries;
    }
    int end() { return prev+entries.size(); }

    Map<String,Object> wire() {
        List<Object> items=new ArrayList<>();
        for (Entry e : entries) items.add(e.wire());
        return map("op",voting?"vote":"append","from",from,"term",term,"prev",prev,
                "prevTerm",prevTerm,"commit",commit,"entries",items);
    }

    static Rpc parse(Map<String,Object> m) {
        fields(m,"op from term prev prevTerm commit entries");
        String op=text(m,"op");
        boolean vote=op.equals("vote");
        if (!vote && !op.equals("append")) throw bad("未知 RPC");
        int from=integer(m,"from",1,3), prev=integer(m,"prev",0,Journal.MAX_ENTRIES);
        int commit=integer(m,"commit",0,Journal.MAX_ENTRIES);
        long term=number(m,"term",1,MAX_TERM), pt=number(m,"prevTerm",0,term);
        if ((prev==0)!=(pt==0) || !(m.get("entries") instanceof List)) throw bad("前序记录错误");
        List<?> raw=(List<?>)m.get("entries");
        if (raw.size()>MAX_BATCH || (vote && (!raw.isEmpty() || commit!=0))) throw bad("批量越界");
        List<Entry> items=new ArrayList<>();
        long lastTerm=pt, time=0;
        for (Object o : raw) {
            Entry e=Entry.from(o);
            if (e.index!=prev+items.size()+1 || e.term>term || e.term<lastTerm || e.time<time)
                throw bad("RPC 日志不连续");
            lastTerm=e.term; time=e.time; items.add(e);
        }
        return new Rpc(vote,from,term,prev,pt,commit,items);
    }

    static final class Reply {
        final boolean accepted;
        final long term;
        final int next;
        Reply(boolean accepted,long term,int next) { this.accepted=accepted; this.term=term; this.next=next; }
        Map<String,Object> wire() { return map("accepted",accepted,"term",term,"next",next); }
        static Reply parse(Map<String,Object> m) {
            fields(m,"accepted term next");
            return new Reply(bool(m,"accepted"),number(m,"term",0,MAX_TERM),integer(m,"next",1,Journal.MAX_ENTRIES+1));
        }
    }
}
