package io.github.andreaacanfora.ordito.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.andreaacanfora.ordito.raft.Entry;
import io.github.andreaacanfora.ordito.raft.Message;
import io.github.andreaacanfora.ordito.raft.Message.AppendEntries;
import io.github.andreaacanfora.ordito.raft.Message.AppendResponse;
import io.github.andreaacanfora.ordito.raft.Message.RequestVote;
import io.github.andreaacanfora.ordito.raft.Message.VoteResponse;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class CodecTest {

    private static final List<Message> MESSAGES = List.of(
            new RequestVote(1, 2, 7, 41, 6, true),
            new VoteResponse(2, 1, 7, true, false),
            new AppendEntries(1, 3, 7, 40, 6, List.of(
                    new Entry(41, 7, new byte[0]),
                    new Entry(42, 7, "SET key value".getBytes(StandardCharsets.UTF_8))), 39, 12),
            new AppendEntries(1, 3, 7, 42, 7, List.of(), 42, 13),
            new AppendResponse(3, 1, 7, true, 42, 12));

    @Test
    void roundTrips() throws IOException {
        for (Message m : MESSAGES) {
            assertEquals(m, Codec.decode(Codec.encode(m)));
        }
    }

    /** A frame cut anywhere, as by a peer killed mid-write, is rejected rather than read short. */
    @Test
    void rejectsEveryTruncation() {
        for (Message m : MESSAGES) {
            byte[] frame = Codec.encode(m);
            for (int len = 0; len < frame.length; len++) {
                byte[] cut = Arrays.copyOf(frame, len);
                assertThrows(IOException.class, () -> Codec.decode(cut), m + " cut to " + len + " bytes");
            }
        }
    }

    @Test
    void rejectsTrailingBytes() {
        for (Message m : MESSAGES) {
            byte[] frame = Arrays.copyOf(Codec.encode(m), Codec.encode(m).length + 1);
            assertThrows(IOException.class, () -> Codec.decode(frame), m.toString());
        }
    }

    @Test
    void rejectsNegativeEntryCount() {
        byte[] frame = Codec.encode(new AppendEntries(1, 3, 7, 42, 7, List.of(), 42, 13));
        // type (1) + from, to (8) + term (8) + prev, prevTerm, commit, readSeq (32), then the count
        ByteBuffer.wrap(frame).putInt(1 + 8 + 8 + 32, -1);
        assertThrows(IOException.class, () -> Codec.decode(frame));
    }
}
