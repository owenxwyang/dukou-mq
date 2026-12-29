package mq;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.io.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static mq.Json.map;

class JournalTest {
    @TempDir Path base;
    private final UUID cluster = UUID.randomUUID();
    private Entry item(int n) { return new Entry(n,1,1000+n,map("op","noop")); }

    @Test void restart() throws Exception {
        Path dir = base.resolve("node");
        try (DiskJournal j = new DiskJournal(dir,1,cluster)) {
            j.persist(1,2,0);
            j.append(Arrays.asList(item(1),item(2)));
            j.persist(1,2,1);
            assertThrows(IOException.class, () -> new DiskJournal(dir,1,cluster));
            assertThrows(IOException.class, () -> j.truncate(0));
        }
        Files.write(dir.resolve("log.idx"),new byte[]{1,2});
        try (DiskJournal j = new DiskJournal(dir,1,cluster)) {
            assertEquals(1,j.commit); assertEquals(2,j.votedFor);
            assertEquals(2,j.last()); assertEquals(16,Files.size(dir.resolve("log.idx")));
            j.truncate(1);
        }
        try (DiskJournal j = new DiskJournal(dir,1,cluster)) { assertEquals(1,j.last()); }
    }
    private Path original() throws Exception {
        Path dir=base.resolve("original");
        try (DiskJournal j=new DiskJournal(dir,1,cluster)) {
            j.persist(1,1,0); j.append(Arrays.asList(item(1),item(2),item(3)));
            j.persist(1,1,2);
        }
        return dir;
    }

    private Path copy(Path dir,String name) throws IOException {
        Path clone=Files.createDirectory(base.resolve(name));
        for (String file : Arrays.asList("log.wal","log.idx","state")) Files.copy(dir.resolve(file),clone.resolve(file));
        return clone;
    }

    @Test void recoverAtEveryUnsealedTearPointAndRetainCompleteEntry() throws Exception {
        Path source=original();
        byte[] frame=DiskJournal.frame(item(4));
        long size=Files.size(source.resolve("log.wal"));
        for (int cut=1; cut<=frame.length; cut++) {
            Path clone=copy(source,"copy"+cut);
            Files.write(clone.resolve("log.wal"),Arrays.copyOf(frame,cut),StandardOpenOption.APPEND);
            try (DiskJournal j=new DiskJournal(clone,1,cluster)) {
                assertEquals(cut==frame.length?4:3,j.last());
                assertEquals(2,j.commit);
                if (cut<frame.length) {
                    assertEquals(cut,Files.size(clone.resolve("torn.bin")));
                    assertEquals(size,Files.size(clone.resolve("log.wal")));
                }
            }
        }
        assertEquals(size,Files.size(source.resolve("log.wal")));
    }

    @Test void sealedDamageOrUnsealedChecksumFailureIsNeverRepaired() throws Exception {
        Path source=original();
        for (int pos : new int[]{0,8,39,42,item(1).size()+40,2*item(1).size()+41}) {
            Path clone=copy(source,"bad"+pos);
            Path wal=clone.resolve("log.wal");
            byte[] before=Files.readAllBytes(wal);
            before[pos]^=1; Files.write(wal,before);
            assertThrows(IOException.class,() -> new DiskJournal(clone,1,cluster));
            assertArrayEquals(before,Files.readAllBytes(wal));
        }
        Path extra=copy(source,"extra");
        byte[] bad=DiskJournal.frame(item(4)); bad[42]^=1;
        Files.write(extra.resolve("log.wal"),bad,StandardOpenOption.APPEND);
        assertThrows(IOException.class,() -> new DiskJournal(extra,1,cluster));
        Path shortTail=copy(source,"short");
        try (RandomAccessFile file=new RandomAccessFile(shortTail.resolve("log.wal").toFile(),"rw")) {
            file.setLength(file.length()-1);
        }
        assertThrows(IOException.class,() -> new DiskJournal(shortTail,1,cluster));
        Path corrupted=copy(source,"term");
        Files.write(corrupted.resolve("state"),new byte[64]);
        assertThrows(IOException.class,() -> new DiskJournal(corrupted,1,cluster));
        assertThrows(IOException.class,() -> new DiskJournal(source,2,cluster));
        assertThrows(IOException.class,() -> new DiskJournal(source,1,UUID.randomUUID()));
    }

    @Test void monotonicHardStateAndCapacity() throws Exception {
        Journal j=new Journal(); j.persist(1,2,0);
        assertThrows(IOException.class,() -> j.persist(1,3,0));
        assertThrows(IOException.class,() -> j.persist(0,0,0));
        j.append(Collections.singletonList(item(1))); j.persist(1,2,1);
        assertThrows(IOException.class,() -> j.persist(1,2,0));
        assertFalse(j.fits(1,Journal.MAX_BYTES,false));
        assertFalse(j.fits(Journal.MAX_ENTRIES-1,1,false));
        assertTrue(j.fits(Journal.MAX_ENTRIES-1,1,true));
    }
}
