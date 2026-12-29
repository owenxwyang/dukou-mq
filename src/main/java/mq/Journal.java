package mq;

import java.io.IOException;
import java.util.*;

/** 单写者日志接口。内存实现用于确定性调度测试，正常启动只使用 DiskJournal。 */
class Journal implements AutoCloseable {
    static final int MAX_ENTRIES = 40000, MAX_BYTES = 32 * 1024 * 1024, MAX_PAYLOAD = 32768;
    final List<Entry> entries = new ArrayList<>();
    final List<Long> offsets = new ArrayList<>();
    long term, bytes;
    int votedFor, commit;
    String recovery = "正常";
    int last() { return entries.size(); }
    Entry get(int i) { return entries.get(i-1); }
    long termAt(int i) { return i == 0 ? 0 : get(i).term; }
    long lastTime() { return last() == 0 ? 0 : get(last()).time; }

    boolean fits(int count, long size, boolean internal) {
        int reserve = internal ? 0 : 128;
        return last()+count <= MAX_ENTRIES-reserve && bytes+size <= MAX_BYTES-reserve*128L;
    }

    void persist(long newTerm, int vote, int committed) throws IOException {
        if (newTerm < term || (newTerm == term && votedFor != 0 && vote != votedFor)
                || vote < 0 || vote > 3 || committed < commit || committed > last())
            throw new IOException("违反任期、投票或提交不变量");
        term = newTerm; votedFor = vote; commit = committed;
    }
    void add(Entry e) throws IOException {
        if (e.index != last()+1 || e.term < termAt(last()) || e.term > term || e.time < lastTime())
            throw new IOException("日志序号、任期或时间不连续");
        if (!fits(1,e.size(),true)) throw new IOException("日志物理容量不足");
        offsets.add(bytes); entries.add(e); bytes += e.size();
    }
    void append(List<Entry> items) throws IOException {
        for (Entry e : items) add(e);
    }
    void truncate(int keep) throws IOException {
        if (keep < commit || keep > last()) throw new IOException("禁止截断已提交前缀");
        if (keep == last()) return;
        bytes = offsets.get(keep);
        offsets.subList(keep,offsets.size()).clear();
        entries.subList(keep,entries.size()).clear();
    }
    @Override public void close() throws IOException {}
}
