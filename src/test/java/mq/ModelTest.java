package mq;

import org.junit.jupiter.api.Test;
import java.util.*;
import static mq.Json.map;
import static org.junit.jupiter.api.Assertions.*;

/**
 * 运行生产 Raft 与队列状态机，替换磁盘、网络、时钟和调度器。消息可延迟、丢弃和重复。
 * 每次事件后立即核对历史，而不仅比较最终快照。用固定种子复现调度。
 */
class ModelTest {
    private static final long[] SEEDS={7,19,43,71,101,307,617,1049,20261226,8675309,92821,171717};
    private static final int STEPS=2200;
    private static final class Packet {
        long at,serial;
        int source,target;
        Rpc request;
        Rpc.Reply response;
    }
    private static final class World {
        final long seed;
        final Random rand;
        final Raft[] nodes=new Raft[4];
        final Journal[] disks=new Journal[4];
        final boolean[] up={false,true,true,true};
        final int[] committed=new int[4];
        final long[] terms=new long[4];
        final Map<Long,Integer> elected=new HashMap<>();
        final Map<Integer,Entry> prefix=new HashMap<>();
        final PriorityQueue<Packet> network=new PriorityQueue<>(Comparator.comparingLong((Packet x) -> x.at).thenComparingLong(x -> x.serial));
        int cut, sent, deliveries, dropped, restarts, issued;
        long time;
        boolean healed;
        World(long seed) {
            this.seed=seed; rand=new Random(seed);
            for (int i=1;i<=3;i++) { disks[i]=new Journal(); reboot(i); }
            restarts=0;
        }
        void reboot(int n) {
            nodes[n]=new Raft(n,disks[n],new Random(rand.nextLong()),() -> 100000+time,time);
            up[n]=true; restarts++;
        }
        void check(int n) {
            Raft node=nodes[n]; Journal j=disks[n];
            if (node.role==Raft.Role.LEADER) {
                Integer old=elected.putIfAbsent(j.term,n);
                if (old!=null && old!=n) fail("同一任期出现两个主节点");
            }
            if (j.term<terms[n] || j.commit<committed[n] || j.commit>j.last() || node.machine.applied!=j.commit)
                fail("任期、提交单调性或应用位置错误");
            if (committed[n]>0 && !j.get(committed[n]).same(prefix.get(committed[n]))) fail("已提交项被改写");
            for (int i=committed[n]+1;i<=j.commit;i++) {
                Entry old=prefix.putIfAbsent(i,j.get(i));
                if (old!=null && !old.same(j.get(i))) fail("不同副本提交不一致，位置 "+i);
            }
            terms[n]=j.term; committed[n]=j.commit;
        }
        void send(int a,int b,Rpc req,Rpc.Reply reply) {
            if (!healed && rand.nextInt(100)<15) { dropped++; return; }
            int count=!healed && rand.nextInt(12)==0?2:1;
            for (int i=0;i<count;i++) {
                Packet p=new Packet(); p.source=a; p.target=b; p.request=req; p.response=reply;
                p.at=time+1+rand.nextInt(healed?12:190); p.serial=++sent;
                network.add(p);
            }
        }
        void step() throws Exception {
            time+=18+rand.nextInt(25);
            if (!healed) {
                if (rand.nextInt(74)==0) cut=rand.nextInt(4);
                if (rand.nextInt(125)==0) {
                    int n=1+rand.nextInt(3);
                    if (up[n]) up[n]=false; else reboot(n);
                }
                if (rand.nextInt(86)==0) reboot(1+rand.nextInt(3));
            }
            while (!network.isEmpty() && network.peek().at<=time) {
                Packet p=network.remove();
                int n=p.target;
                if (!up[n] || cut==n || p.source==cut) { dropped++; continue; }
                if (p.response==null) send(n,p.source,p.request,nodes[n].receive(p.request,time));
                else nodes[n].onReply(p.source,p.request,p.response,time);
                deliveries++; check(n);
            }
            for (int n=1;n<=3;n++) if (up[n]) {
                Raft node=nodes[n];
                node.tick(time);
                if (!healed && node.ready() && rand.nextInt(5)==0) {
                    node.submit(map("op","create","topic","t","partitions",3,"requestId","r"+(++issued)));
                }
                check(n);
                for (int p=1;p<=3;p++) if (n!=p) {
                    Rpc req=node.outbound(p,time);
                    if (req!=null) send(n,p,req,null);
                }
            }
        }
        void run() throws Exception {
            for (int i=0;i<STEPS;i++) step();
            cut=0; healed=true;
            for (int n=1;n<=3;n++) if (!up[n]) reboot(n);
            for (int i=0;i<200;i++) step();
            int leaders=0;
            for (int i=1;i<=3;i++) if (nodes[i].ready()) {
                nodes[i].submit(map("op","create","topic","barrier","partitions",1,"requestId","healed"));
                leaders++;
            }
            assertEquals(1,leaders);
            for (int i=0;i<100;i++) step();
            for (int i=1;i<=3;i++) {
                assertEquals(disks[i].last(),disks[i].commit);
                assertEquals(nodes[1].machine.prefixHash,nodes[i].machine.prefixHash);
                assertTrue(disks[i].commit>1);
                for (int k=1;k<=disks[i].commit;k++) assertTrue(prefix.get(k).same(disks[i].get(k)));
            }
            System.out.printf("MODEL seed=%d steps=%d rpc=%d dropped=%d restarts=%d elections=%d committed=%d%n",
                    seed,STEPS+300,deliveries,dropped,restarts,elected.size(),prefix.size());
        }
    }
    @Test void randomizedSchedule() throws Exception {
        for (long seed : SEEDS) {
            World w=new World(seed);
            try { w.run(); }
            catch (AssertionError | Exception problem) {
                throw new AssertionError("seed="+seed+" mono="+w.time+" packet="+w.deliveries,problem);
            }
        }
    }
}
