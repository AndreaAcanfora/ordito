package io.github.andreaacanfora.ordito.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.andreaacanfora.ordito.raft.Entry;
import io.github.andreaacanfora.ordito.raft.HardState;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DiskStorageTest {

    @TempDir
    Path dir;

    private static Entry entry(long index, long term, String data) {
        return new Entry(index, term, data.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void emptyDirectoryLoadsNothing() throws IOException {
        try (var disk = new DiskStorage(dir)) {
            assertEquals(HardState.INITIAL, disk.loaded().hardState());
            assertEquals(List.of(), disk.loaded().entries());
            assertEquals(0, disk.loaded().truncatedBytes());
        }
    }

    @Test
    void reloadsWhatWasSaved() throws IOException {
        var state = new HardState(3, 2, 0);
        var entries = List.of(entry(1, 1, ""), entry(2, 3, "SET a 1"), entry(3, 3, "SET b 2"));
        try (var disk = new DiskStorage(dir)) {
            disk.save(state, 1, entries);
        }
        try (var disk = new DiskStorage(dir)) {
            assertEquals(state, disk.loaded().hardState());
            assertEquals(entries, disk.loaded().entries());
        }
    }

    /** A follower replacing a deposed leader's tail keeps the prefix and the new entries only. */
    @Test
    void overwritesAConflictingSuffix() throws IOException {
        try (var disk = new DiskStorage(dir)) {
            disk.save(new HardState(2, 1, 0), 1,
                    List.of(entry(1, 1, "SET a 1"), entry(2, 2, "SET b 2"), entry(3, 2, "SET c 3")));
            // Same length as the entries it replaces, so only the truncation keeps entry 3 out.
            disk.save(new HardState(3, 1, 0), 2, List.of(entry(2, 3, "SET x 9")));
        }
        try (var disk = new DiskStorage(dir)) {
            assertEquals(List.of(entry(1, 1, "SET a 1"), entry(2, 3, "SET x 9")), disk.loaded().entries());
            // And appending after a reload continues from the right offset.
            disk.save(null, 3, List.of(entry(3, 3, "SET y 8")));
        }
        try (var disk = new DiskStorage(dir)) {
            assertEquals(List.of(entry(1, 1, "SET a 1"), entry(2, 3, "SET x 9"), entry(3, 3, "SET y 8")),
                    disk.loaded().entries());
        }
    }

    @Test
    void cutsATornTail() throws IOException {
        var entries = List.of(entry(1, 1, "SET a 1"), entry(2, 1, "SET b 2"));
        try (var disk = new DiskStorage(dir)) {
            disk.save(new HardState(1, 1, 0), 1, entries);
        }
        Path log = dir.resolve("raft.log");
        long whole = Files.size(log);
        // Half of a third record, as a crash in the middle of a write leaves it.
        Files.write(log, new byte[] {0, 0, 0, 40, 1, 2, 3, 4, 5}, StandardOpenOption.APPEND);
        try (var disk = new DiskStorage(dir)) {
            assertEquals(entries, disk.loaded().entries());
            assertEquals(9, disk.loaded().truncatedBytes());
        }
        assertEquals(whole, Files.size(log));
    }

    @Test
    void stopsAtACorruptRecord() throws IOException {
        try (var disk = new DiskStorage(dir)) {
            disk.save(new HardState(1, 1, 0), 1, List.of(entry(1, 1, "SET a 1"), entry(2, 1, "SET b 2")));
        }
        Path log = dir.resolve("raft.log");
        byte[] bytes = Files.readAllBytes(log);
        bytes[bytes.length - 1] ^= 1; // flip a bit in the last entry's data
        Files.write(log, bytes);
        try (var disk = new DiskStorage(dir)) {
            assertEquals(List.of(entry(1, 1, "SET a 1")), disk.loaded().entries());
        }
    }

    /** A change of commit alone is written lazily, but close flushes it. */
    @Test
    void flushesALazyCommitOnClose() throws IOException {
        try (var disk = new DiskStorage(dir)) {
            disk.save(new HardState(1, 1, 0), 1, List.of(entry(1, 1, "")));
            disk.save(new HardState(1, 1, 1), 0, List.of());
        }
        try (var disk = new DiskStorage(dir)) {
            assertEquals(new HardState(1, 1, 1), disk.loaded().hardState());
        }
    }

    @Test
    void rejectsACorruptStateFile() throws IOException {
        try (var disk = new DiskStorage(dir)) {
            disk.save(new HardState(4, 2, 0), 0, List.of());
        }
        Path state = dir.resolve("raft.state");
        byte[] bytes = Files.readAllBytes(state);
        bytes[0] ^= 1;
        Files.write(state, bytes);
        assertThrows(IOException.class, () -> new DiskStorage(dir));
    }
}
