package mq;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.file.*;
import java.util.*;
import java.util.zip.CRC32;
import static java.nio.file.StandardOpenOption.*;

/**
 * 追加 WAL + 64 字节的持久化状态 + 可重建的偏移表。任何 I/O 异常都交给上层隔离节点。
 * durableLast 保护已经发出成功追加响应、但本地 commit 尚未前移的记录。
 */
final class DiskJournal extends Journal {
    private static final int RECORD = 0x44514d31, STATE = 0x44515331, HEADER = 40;
    private final Path dir;
    private final UUID cluster;
    private final int id;
    private FileChannel lockFile, directory;
    private FileLock lock;
    private RandomAccessFile wal, idx;
    private int durableLast;
    private long durableBytes;
    private boolean cutting;

    DiskJournal(Path dir, int id, UUID cluster) throws IOException {
        this.dir = dir;
        this.id = id;
        this.cluster = cluster;
        boolean fresh = !Files.exists(dir, LinkOption.NOFOLLOW_LINKS);
        if (fresh) Files.createDirectory(dir);
        if (!Files.isDirectory(dir,LinkOption.NOFOLLOW_LINKS)) throw new IOException("数据目录必须是实际目录");
        for (String name : Arrays.asList("node.lock","log.wal","log.idx","state","state.next","torn.bin")) {
            Path file = dir.resolve(name);
            if (Files.isSymbolicLink(file) || (Files.exists(file) && !Files.isRegularFile(file)))
                throw new IOException("非法数据文件 " + name);
        }
        try {
            lockFile = FileChannel.open(dir.resolve("node.lock"), CREATE, WRITE);
            try { lock = lockFile.tryLock(); }
            catch (OverlappingFileLockException e) { throw new IOException("目录已锁定",e); }
            if (lock == null) throw new IOException("目录已锁定");
            directory = FileChannel.open(dir,READ);
            if (!fresh) {
                if (!Files.exists(dir.resolve("log.wal"))) throw new IOException("WAL 缺失，拒绝初始化");
                readState();
            }
            wal = new RandomAccessFile(dir.resolve("log.wal").toFile(),"rw");
            if (fresh) { wal.getChannel().force(true); writeState(false); }
            else recover();
            idx = new RandomAccessFile(dir.resolve("log.idx").toFile(),"rw");
            rebuild();
        } catch (IOException | RuntimeException e) {
            close();
            throw e;
        }
    }

    private static int crc(byte[] data,int length) {
        CRC32 crc = new CRC32(); crc.update(data,0,length); return (int)crc.getValue();
    }

    private void readState() throws IOException {
        Path file = dir.resolve("state");
        if (Files.size(file) != 64) throw new IOException("元数据长度损坏");
        byte[] buf = Files.readAllBytes(file);
        ByteBuffer b = ByteBuffer.wrap(buf);
        if (b.getInt(60) != crc(buf,60) || b.getInt()!=STATE || b.getInt()!=1 || b.getInt()!=id
                || !new UUID(b.getLong(),b.getLong()).equals(cluster))
            throw new IOException("元数据校验或成员身份错误");
        term = b.getLong(); votedFor = b.getInt(); commit = b.getInt();
        durableLast = b.getInt(); durableBytes = b.getLong();
        int flag = b.getInt(); cutting = flag==1;
        if (term < 0 || term > Protocol.MAX_TERM || votedFor < 0 || votedFor > 3 || commit < 0
                || commit > durableLast || durableLast > MAX_ENTRIES || durableBytes < 0
                || durableBytes > MAX_BYTES || flag<0 || flag>1)
            throw new IOException("元数据越界");
    }

    private void writeState(boolean cut) throws IOException {
        byte[] buf = new byte[64];
        ByteBuffer b = ByteBuffer.wrap(buf);
        b.putInt(STATE).putInt(1).putInt(id).putLong(cluster.getMostSignificantBits()).putLong(cluster.getLeastSignificantBits());
        b.putLong(term).putInt(votedFor).putInt(commit).putInt(last()).putLong(bytes).putInt(cut?1:0);
        b.putInt(crc(buf,60)); b.flip();
        Path tmp = dir.resolve("state.next");
        try (FileChannel f = FileChannel.open(tmp,CREATE,TRUNCATE_EXISTING,WRITE)) {
            while (b.hasRemaining()) f.write(b);
            f.force(true);
        }
        Files.move(tmp,dir.resolve("state"),StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        directory.force(true);
        durableLast = last(); durableBytes = bytes; cutting = cut;
    }

    private void recover() throws IOException {
        long length = wal.length();
        if (length < durableBytes || length > MAX_BYTES) throw new IOException("WAL 已持久化前缀缺失或文件越界");
        // 先完整校验保留区，任何损坏都不能靠截尾绕过。
        while (last() < durableLast) readOne(durableBytes,false);
        if (bytes != durableBytes) throw new IOException("WAL 与元数据边界不符");
        if (cutting) {
            wal.setLength(bytes);
            wal.getChannel().force(true);
            recovery = "已完成冲突后缀截断";
            writeState(false);
        } else if (length > bytes) {
            while (bytes < length) {
                if (!readOne(length,true)) {
                    byte[] torn = new byte[(int)(length-bytes)];
                    wal.seek(bytes); wal.readFully(torn);
                    Files.write(dir.resolve("torn.bin"),torn,CREATE,TRUNCATE_EXISTING,WRITE);
                    wal.setLength(bytes);
                    recovery = "隔离未完成尾记录 " + torn.length + " 字节";
                    break;
                }
            }
            wal.getChannel().force(true);
            writeState(false);
        }
        wal.seek(bytes);
    }

    /** false 只可能表示未封口区的末条不完整。完整但校验失败的记录永远报错。 */
    private boolean readOne(long boundary, boolean allowTorn) throws IOException {
        long left = boundary-bytes;
        if (left<=0) throw new IOException("缺少已持久化记录");
        byte[] h = new byte[HEADER];
        wal.seek(bytes); wal.readFully(h,0,(int)Math.min(left,HEADER));
        ByteBuffer b = ByteBuffer.wrap(h);
        if (left < HEADER) {
            byte[] prefix = ByteBuffer.allocate(8).putInt(RECORD).putShort((short)1).putShort((short)0).array();
            for (int i=0; i<Math.min(left,8); i++) if (h[i]!=prefix[i]) throw new IOException("尾记录标识错误");
            if (allowTorn) return false;
            throw new IOException("已持久化记录头撕裂");
        }
        if (b.getInt()!=RECORD || b.getShort()!=1 || b.getShort()!=0 || b.getInt(36)!=crc(h,36))
            throw new IOException("WAL 记录头损坏 @" + bytes);
        int n = b.getInt(); long i = b.getLong(), t = b.getLong(), at = b.getLong();
        if (n<2 || n>MAX_PAYLOAD || i!=last()+1 || t>term || t<termAt(last()) || t<1
                || at<lastTime() || at>Protocol.MAX_TIME) throw new IOException("WAL 元数据非法 @" + bytes);
        if (left < 44L+n) {
            if (allowTorn) return false;
            throw new IOException("已持久化内容撕裂");
        }
        byte[] payload = new byte[n]; wal.readFully(payload);
        if (wal.readInt()!=crc(payload,n)) throw new IOException("WAL 数据校验错误 @" + bytes);
        try {
            Entry entry = new Entry((int)i,t,at,Json.parse(payload));
            if (!Arrays.equals(payload,entry.payload)) throw new IOException("记录编码不规范");
            add(entry);
        } catch (IllegalArgumentException e) { throw new IOException("WAL 指令损坏",e); }
        return true;
    }

    static byte[] frame(Entry e) {
        byte[] buf = new byte[e.size()];
        ByteBuffer b = ByteBuffer.wrap(buf);
        b.putInt(RECORD).putShort((short)1).putShort((short)0).putInt(e.payload.length);
        b.putLong(e.index).putLong(e.term).putLong(e.time);
        b.putInt(crc(buf,36)).put(e.payload).putInt(crc(e.payload,e.payload.length));
        return buf;
    }

    private void rebuild() throws IOException {
        idx.setLength(0); idx.seek(0);
        ByteBuffer b = ByteBuffer.allocate(last()*8);
        for (long pos : offsets) b.putLong(pos);
        idx.write(b.array());
    }

    @Override void append(List<Entry> items) throws IOException {
        if (items.isEmpty()) return;
        wal.seek(bytes); idx.seek(last()*8L);
        for (Entry e : items) {
            long pos = bytes;
            add(e);
            wal.write(frame(e));
            idx.writeLong(pos);
        }
        wal.getChannel().force(true);
        writeState(false);
    }
    @Override void truncate(int keep) throws IOException {
        if (keep == last()) return;
        super.truncate(keep);
        // 在物理截断前先记录意图。两步之间崩溃时，恢复会完成相同的截断。
        writeState(true);
        wal.setLength(bytes); wal.getChannel().force(true);
        idx.setLength(keep*8L);
        writeState(false);
    }
    @Override void persist(long newTerm, int vote, int committed) throws IOException {
        super.persist(newTerm,vote,committed);
        writeState(false);
    }
    @Override public void close() throws IOException {
        IOException err = null;
        for (Closeable c : new Closeable[]{idx,wal,directory,lockFile}) {
            if (c != null) try { c.close(); } catch (IOException e) { err=e; }
        }
        if (err!=null) throw err;
    }
}
