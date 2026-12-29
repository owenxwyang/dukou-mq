package mq;

import java.util.*;
import java.util.zip.CRC32;
import static java.nio.charset.StandardCharsets.UTF_8;
import static mq.Protocol.*;
import static mq.Json.map;

/**
 * 只接受已提交指令。没有 I/O、线程、随机数或系统时钟。
 * 消息只存一份，每个消费组另有稀疏投递状态与各分区的连续进度。
 */
final class Machine {
    static final long MEMBER_MS = 30000, VISIBILITY_MS = 12000, BACKOFF_MS = 500;
    static final int ATTEMPTS = 3, MESSAGE_CAP = 8000, GROUP_CAP = 24, TOPIC_CAP = 32;
    private final Map<String,Topic> topics = new LinkedHashMap<>();
    private final Map<String,Receipt> receipts = new HashMap<>();
    private final Deque<Map<String,Object>> events = new ArrayDeque<>();
    private int groups, sent, acked, failures, dedupHits;
    int applied;
    long now, nextAlarm = Long.MAX_VALUE;
    String prefixHash = "";

    /**
     * 请求参数复用 WAL 中已有的规范字节。拉取回执只冻结消息引用和当次投递次数。
     * 代次、租约和令牌从原指令还原，绝不能读取后来已改变的 Slot。
     */
    private static final class Receipt {
        final Entry original;
        Map<String,Object> result;
        List<Message> batch;
        byte[] attempts;

        Receipt(Entry original) { this.original=original; }
        Map<String,Object> reply(boolean duplicate) {
            Map<String,Object> out=new LinkedHashMap<>(result);
            if (batch!=null) {
                List<Object> items=new ArrayList<>(batch.size());
                for (int i=0;i<batch.size();i++) {
                    Map<String,Object> item=batch.get(i).details();
                    item.put("attempt",(int)attempts[i]);
                    item.put("delivery",token(original.index,i));
                    item.put("until",original.time+VISIBILITY_MS);
                    item.put("generation",result.get("generation"));
                    items.add(item);
                }
                out.put("messages",items);
            }
            if (duplicate) out.put("duplicate",true);
            return out;
        }
    }
    private static String token(int index,int position) { return "d"+index+"-"+position; }

    private static final class Topic {
        final String name;
        final List<List<Message>> partitions = new ArrayList<>();
        final List<Message> history = new ArrayList<>();
        final Map<String,Group> groups = new LinkedHashMap<>();
        Topic(String name, int count) {
            this.name = name;
            for (int i=0; i<count; i++) partitions.add(new ArrayList<>());
        }
    }

    private static final class Message {
        final int index, partition, offset;
        final String id, key, businessId, body, target, source, requestId;
        final long created, available;
        Message(Entry e, Topic t, String key, String businessId, String body, long delay, String target, String source) {
            index=e.index; id="m"+index; this.key=key; this.businessId=businessId; this.body=body;
            requestId = text(e.cmd,"requestId");
            this.target=target; this.source=source;
            CRC32 crc = new CRC32(); crc.update(key.getBytes(UTF_8));
            partition = (int)(crc.getValue()%t.partitions.size());
            List<Message> log = t.partitions.get(partition);
            offset=log.size(); created=e.time; available=created+delay;
            log.add(this); t.history.add(this);
        }
        boolean visibleTo(String name) { return target==null || target.equals(name); }
        Map<String,Object> identity() {
            return map("messageId",id,"key",key,"businessId",businessId,"partition",partition,
                    "offset",offset,"createdAt",created,"availableAt",available,"requestId",requestId);
        }
        Map<String,Object> details() {
            Map<String,Object> out = identity();
            out.put("index",index); out.put("body",body); out.put("targetGroup",target);
            out.put("source",source); return out;
        }
    }

    private enum Phase { INFLIGHT, RETRY, ACKED, DEAD, REDRIVEN }

    private static final class Slot {
        final Message msg;
        Phase phase;
        int attempts, generation;
        long until, failedAt;
        String token, member, reason;
        Slot(Message msg) { this.msg=msg; }
        boolean done() { return phase==Phase.ACKED || phase==Phase.DEAD || phase==Phase.REDRIVEN; }
    }

    private static final class Group {
        final String name;
        final Topic topic;
        final TreeMap<String,Long> members = new TreeMap<>();
        final Map<String,Slot> slots = new HashMap<>();
        final Map<String,Slot> active = new LinkedHashMap<>();
        final Map<String,String> successful = new HashMap<>();
        final int[] floor;
        int generation, nextPart;
        Group(String name, Topic topic) {
            this.name=name; this.topic=topic; floor=new int[topic.partitions.size()];
        }
        List<Integer> assigned(String member) {
            List<Integer> result = new ArrayList<>();
            int position = new ArrayList<>(members.keySet()).indexOf(member);
            if (position >= 0) for (int p=position; p<floor.length; p+=members.size()) result.add(p);
            return result;
        }
        // floor 指向第一个未完成的位置，只有连续终态或其他组专属记录才允许越过。
        void advance(int p) {
            List<Message> log = topic.partitions.get(p);
            while (floor[p]<log.size()) {
                Message m=log.get(floor[p]);
                Slot s=slots.get(m.id);
                if (m.visibleTo(name) && (s==null || !s.done())) break;
                floor[p]++;
            }
        }
    }

    private void event(String kind, String topic, String group, String detail) {
        events.addFirst(map("index",applied,"time",now,"kind",kind,"topic",topic,"group",group,"detail",detail));
        if (events.size()>60) events.removeLast();
    }

    Map<String,Object> apply(Entry e) {
        if (e.index!=applied+1 || e.time<now) throw new IllegalStateException("状态机应用次序错误");
        applied=e.index; now=e.time;
        prefixHash=Entry.digest(prefixHash.getBytes(UTF_8),Json.bytes(e.wire()));
        if (now>=nextAlarm) expire();
        String op=text(e.cmd,"op");
        if (op.equals("noop")) {
            event("任期","", "", "任期 "+e.term+" 的首条记录已提交");
            return map("ok",true);
        }
        if (op.equals("tick")) return map("ok",true);
        String id=text(e.cmd,"requestId");
        Receipt previous=receipts.get(id);
        if (previous!=null) {
            if (!Arrays.equals(previous.original.payload,e.payload)) return error("ID_CONFLICT","请求号已用于不同参数");
            dedupHits++;
            return previous.reply(true);
        }
        Receipt receipt=new Receipt(e);
        receipt.result=execute(e,op,receipt);
        receipt.result.put("originalIndex",e.index);
        receipts.put(id,receipt);
        return receipt.reply(false);
    }

    private void expire() {
        nextAlarm=Long.MAX_VALUE;
        for (Topic topic : topics.values()) for (Group g : topic.groups.values()) {
            boolean changed=g.members.values().removeIf(deadline -> deadline<=now);
            for (long until : g.members.values()) nextAlarm=Math.min(nextAlarm,until);
            for (Slot s : new ArrayList<>(g.active.values())) {
                if (s.until<=now) fail(g,s,"确认超时",s.until);
                else nextAlarm=Math.min(nextAlarm,s.until);
            }
            if (changed) rebalance(g,"成员超时");
        }
    }
    private void rebalance(Group g,String reason) {
        g.generation++;
        for (Slot s : new ArrayList<>(g.active.values())) fail(g,s,"代次变化",now);
        event("分配",g.topic.name,g.name,reason+" · 第 "+g.generation+" 代 · "+g.members.size()+" 人");
    }

    private void fail(Group g, Slot s, String reason, long at) {
        g.active.remove(s.token); failures++;
        s.failedAt=at; s.reason=reason;
        if (s.attempts>=ATTEMPTS) {
            s.phase=Phase.DEAD;
            g.advance(s.msg.partition);
            event("死信",g.topic.name,g.name,s.msg.id+" · "+reason+" · "+s.attempts+" 次");
        } else {
            s.phase=Phase.RETRY;
            s.until=at+(BACKOFF_MS << (s.attempts-1));
            event("退避",g.topic.name,g.name,s.msg.id+" · "+reason+" · "+(s.until-at)+" ms");
        }
    }

    private Map<String,Object> execute(Entry e, String op, Receipt receipt) {
        Map<String,Object> c=e.cmd;
        String name=text(c,"topic");
        Topic t=topics.get(name);
        if (op.equals("create")) {
            int n=integer(c,"partitions",1,16);
            if (t!=null && t.partitions.size()!=n) return error("TOPIC_CONFLICT","主题已存在，分区数不同");
            if (t==null) {
                if (topics.size()>=TOPIC_CAP) return error("CAPACITY","主题达到上限");
                topics.put(name,new Topic(name,n)); event("主题",name,"","创建 "+n+" 个分区");
            }
            return map("ok",true,"topic",name,"partitions",n);
        }
        if (t==null) return error("NO_TOPIC","请先创建主题");
        if (op.equals("send")) {
            if (sent>=MESSAGE_CAP) return error("CAPACITY","已达消息上限，请换新集群");
            Message m=new Message(e,t,text(c,"key"),text(c,"businessId"),text(c,"body"),
                    number(c,"delayMs",0,86400000),null,null);
            sent++;
            event("写入",name,"",m.id+" · P"+m.partition+" / "+m.offset+(m.available>now?" · 延迟":""));
            Map<String,Object> r=m.identity(); r.put("ok",true); return r;
        }
        String group=text(c,"group"), member=(String)c.get("member");
        Group g=t.groups.get(group);
        if (op.equals("poll") || op.equals("join")) {
            if (g==null) {
                if (groups>=GROUP_CAP) return error("CAPACITY","消费组达到上限");
                groups++; g=new Group(group,t); t.groups.put(group,g);
                for (int p=0; p<g.floor.length; p++) g.advance(p);
            }
            if (g.members.size()>=16 && !g.members.containsKey(member)) return error("CAPACITY","成员达到上限");
            boolean added=g.members.put(member,now+MEMBER_MS)==null;
            nextAlarm=Math.min(nextAlarm,now+MEMBER_MS);
            if (added) rebalance(g,member+" 加入");
            List<Integer> parts=g.assigned(member);
            Map<String,Object> result=map("ok",true,"generation",g.generation,"assigned",parts,"memberUntil",now+MEMBER_MS);
            if (op.equals("poll")) poll(g,member,parts,integer(c,"limit",1,16),receipt);
            return result;
        }
        if (g==null) return error("NO_GROUP","消费组不存在");
        if (op.equals("leave")) {
            if (g.members.remove(member)!=null) rebalance(g,member+" 离开");
            return map("ok",true,"generation",g.generation);
        }
        if (op.equals("redrive")) {
            Slot s=g.slots.get(text(c,"messageId"));
            if (s==null || s.phase!=Phase.DEAD) return error("NOT_DEAD","消息不在此组的死信列表中");
            if (sent>=MESSAGE_CAP) return error("CAPACITY","达到消息上限，原死信已保留");
            Message old=s.msg, m=new Message(e,t,old.key,old.businessId,old.body,0,group,old.id);
            sent++; s.phase=Phase.REDRIVEN;
            for (Group other : t.groups.values()) if (other!=g) other.advance(m.partition);
            event("重投",name,group,old.id+" → "+m.id);
            return map("ok",true,"messageId",m.id,"source",old.id,"offset",m.offset,"partition",m.partition);
        }
        String token=text(c,"delivery");
        Slot s=g.active.get(token);
        if (s==null && op.equals("ack") && member.equals(g.successful.get(token)))
            return map("ok",true,"alreadyAcked",true);
        if (s==null || !member.equals(s.member) || g.generation!=s.generation || !g.members.containsKey(member))
            return error("STALE_DELIVERY","投递号已过期、代次变化或成员不匹配，请重新拉取");
        if (op.equals("ack")) {
            g.active.remove(token); g.successful.put(token,member);
            s.phase=Phase.ACKED; g.advance(s.msg.partition); acked++;
            event("确认",name,group,s.msg.id+" · "+member+" · P"+s.msg.partition);
            return map("ok",true,"messageId",s.msg.id,"cursor",g.floor[s.msg.partition]);
        }
        fail(g,s,"主动失败",now);
        return map("ok",true,"messageId",s.msg.id,"dead",s.phase==Phase.DEAD,
                "retryAt",s.phase==Phase.DEAD?null:s.until,"attempt",s.attempts);
    }

    private void poll(Group g,String member,List<Integer> parts,int limit,Receipt receipt) {
        List<Message> out=receipt.batch=new ArrayList<>(limit);
        receipt.attempts=new byte[limit];
        if (parts.isEmpty()) return;
        int first=g.nextPart++ % parts.size();
        for (int j=0; j<parts.size() && out.size()<limit; j++) {
            int p=parts.get((first+j)%parts.size());
            List<Message> log=g.topic.partitions.get(p);
            for (int i=g.floor[p]; i<log.size() && out.size()<limit && g.active.size()<64; i++) {
                Message m=log.get(i);
                if (!m.visibleTo(g.name) || m.available>now) continue;
                Slot s=g.slots.get(m.id);
                if (s!=null && (s.phase!=Phase.RETRY || s.until>now)) continue;
                if (s==null) { s=new Slot(m); g.slots.put(m.id,s); }
                s.phase=Phase.INFLIGHT; s.token=token(applied,out.size());
                s.generation=g.generation; s.member=member; s.attempts++; s.until=now+VISIBILITY_MS;
                nextAlarm=Math.min(nextAlarm,s.until); g.active.put(s.token,s);
                receipt.attempts[out.size()]=(byte)s.attempts;
                out.add(m);
                event("领取",g.topic.name,g.name,m.id+" · "+member+" · 第 "+s.attempts+" 次");
            }
        }
    }

    Map<String,Object> view(Map<String,Object> query,long readTime) {
        long at=Math.max(now,readTime);
        String op=text(query,"op");
        if (op.equals("overview")) {
            List<Object> ts=new ArrayList<>(), gs=new ArrayList<>();
            for (Topic t : topics.values()) {
                List<Integer> ends=new ArrayList<>();
                int delayed=0;
                for (List<Message> part : t.partitions) {
                    ends.add(part.size());
                    for (Message m : part) if (m.available>at) delayed++;
                }
                ts.add(map("topic",t.name,"ends",ends,"messages",t.history.size(),"delayed",delayed));
                for (Group g : t.groups.values()) gs.add(summary(g,at));
            }
            return map("ok",true,"time",at,"topics",ts,"groups",gs,"events",new ArrayList<>(events),
                    "sent",sent,"acked",acked,"failures",failures,"dedupHits",dedupHits,"messageCap",MESSAGE_CAP,
                    "memberMs",MEMBER_MS,"visibilityMs",VISIBILITY_MS,"attempts",ATTEMPTS);
        }
        Topic t=topics.get(text(query,"topic"));
        if (t==null) return error("NO_TOPIC","主题不存在");
        boolean dead=op.equals("dead");
        Group g=dead?t.groups.get(text(query,"group")):null;
        if (dead && g==null) return error("NO_GROUP","消费组不存在");
        int after=integer(query,"after",0,Journal.MAX_ENTRIES), limit=integer(query,"limit",1,100);
        List<Object> items=new ArrayList<>();
        boolean more=false;
        for (Message m : t.history) {
            if (m.index<=after) continue;
            Slot s=dead?g.slots.get(m.id):null;
            if (dead && (s==null || s.phase!=Phase.DEAD)) continue;
            if (items.size()==limit) { more=true; break; }
            Map<String,Object> item=m.details();
            if (dead) { item.put("reason",s.reason); item.put("failedAt",s.failedAt); item.put("attempt",s.attempts); }
            items.add(item); after=m.index;
        }
        return map("ok",true,"items",items,"after",after,"more",more);
    }

    private Map<String,Object> summary(Group g,long at) {
        int lag=0, delayed=0, waiting=0, retry=0, dead=0, completed=0;
        List<Object> cursors=new ArrayList<>(), members=new ArrayList<>();
        for (String member : g.members.keySet())
            members.add(map("member",member,"until",g.members.get(member),"assigned",g.assigned(member)));
        for (int p=0; p<g.floor.length; p++) {
            int outstanding=0;
            List<Message> log=g.topic.partitions.get(p);
            for (Message m : log) {
                if (!m.visibleTo(g.name)) continue;
                Slot s=g.slots.get(m.id);
                if (s!=null && s.done()) {
                    if (s.phase==Phase.DEAD) dead++;
                    if (s.phase==Phase.ACKED) completed++;
                    continue;
                }
                outstanding++;
                if (s!=null && s.phase==Phase.INFLIGHT) continue;
                if (m.available>at) delayed++;
                else if (s!=null && s.until>at) waiting++;
                else if (s!=null) retry++;
            }
            lag+=outstanding;
            cursors.add(map("partition",p,"cursor",g.floor[p],"end",log.size(),"lag",outstanding));
        }
        return map("topic",g.topic.name,"group",g.name,"generation",g.generation,"members",members,
                "partitions",cursors,"lag",lag,"inflight",g.active.size(),"delayed",delayed,"backoff",waiting,
                "retryReady",retry,"dead",dead,"acked",completed,"ready",lag-delayed-g.active.size()-waiting);
    }
}
