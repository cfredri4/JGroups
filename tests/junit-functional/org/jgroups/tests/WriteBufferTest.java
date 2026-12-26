package org.jgroups.tests;

import org.jgroups.Global;
import org.jgroups.nio.WriteBuffer;
import org.testng.annotations.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.NotYetConnectedException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

@Test(groups=Global.FUNCTIONAL)
public class WriteBufferTest {

    public void testWriteAndReuse() throws Exception {
        WriteBuffer buf=new WriteBuffer(2);
        MockSocketChannel ch=new MockSocketChannel().recorder(ByteBuffer.allocate(16));
        assert buf.ensureCapacity(2);
        buf.add(true, buffer("ab")).add(true, buffer("cd"));
        assert buf.size() == 2 && buf.remaining() == 4;
        assert buf.write(ch.bytesToWrite(4));
        assert buf.size() == 0 && buf.remaining() == 0;

        buf.add(buffer("ef"), buffer("gh"));
        assert buf.write(ch.bytesToWrite(4));
        assert buf.size() == 0;
        assertRecorded(ch, "abcdefgh");
    }

    public void testPartialWriteAndCapacity() throws Exception {
        WriteBuffer buf=new WriteBuffer(3).add(buffer("ab"), buffer("cd"), buffer("ef"));
        MockSocketChannel ch=new MockSocketChannel().recorder(ByteBuffer.allocate(16));

        buf.add(buffer("discard"), buffer("also discard"));
        assert buf.size() == 3 && buf.remaining() == 6;
        assert !buf.ensureCapacity(1);
        assert !buf.write(ch.bytesToWrite(3));
        assert buf.size() == 2 && buf.remaining() == 3;
        assert !buf.ensureCapacity(2);

        // A consumed slot can be reused by compacting the array.
        buf.add(buffer("gh"));
        assert buf.size() == 3 && buf.remaining() == 5;
        assert buf.write(ch.bytesToWrite(5));
        assertRecorded(ch, "abcdefgh");
    }

    public void testCopyOnlyOnce() throws Exception {
        ByteBuffer a=buffer("abcd");
        ByteBuffer direct=ByteBuffer.allocateDirect(6).put(buffer("XefghY")).flip();
        ByteBuffer b=direct.position(1).limit(5).asReadOnlyBuffer();
        WriteBuffer buf=new WriteBuffer(2).add(a, b);
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(16));

        assert !buf.write(ch.bytesToWrite(2));
        assert !buf.write(ch.bytesToWrite(0));
        ByteBuffer[] copies=ch.last_buffers;
        assert copies[0] != a && copies[1] != b;
        assert copies[0].remaining() == 2 && copies[1].remaining() == 4;

        // Both the original heap buffer and direct backing storage may now be reused.
        a.putInt(0, 0);
        direct.putInt(1, 0);

        assert !buf.write(ch.bytesToWrite(0));
        assert ch.last_buffers[0] == copies[0] && ch.last_buffers[1] == copies[1];

        // Progress inside an owned buffer must not lead to another copy.
        assert !buf.write(ch.bytesToWrite(1));
        assert !buf.write(ch.bytesToWrite(0));
        assert ch.last_buffers[0] == copies[0] && ch.last_buffers[1] == copies[1];
        assert buf.write(ch.bytesToWrite(5));
        assertRecorded(ch, "abcdefgh");
    }

    public void testCopyAfterCompaction() throws Exception {
        WriteBuffer buf=new WriteBuffer(4).add(buffer("ab"), buffer("cd"), buffer("ef"));
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(16));

        assert !buf.write(ch.bytesToWrite(0));
        assert !buf.write(ch.bytesToWrite(0));
        ByteBuffer[] copies=ch.last_buffers;
        assert !buf.write(ch.bytesToWrite(3));

        // This compacts the old, owned buffers and appends two borrowed buffers.
        ByteBuffer d=buffer("gh"), e=buffer("ij");
        buf.add(d, e);
        assert !buf.write(ch.bytesToWrite(0));
        d.putShort(0, (short)0);
        e.putShort(0, (short)0);
        assert !buf.write(ch.bytesToWrite(0));
        assert ch.last_buffers.length == 4;
        assert ch.last_buffers[0] == copies[1] && ch.last_buffers[1] == copies[2];
        assert ch.last_buffers[2] != d && ch.last_buffers[3] != e;

        assert buf.write(ch.bytesToWrite(7));
        assertRecorded(ch, "abcdefghij");
    }

    public void testCopyAfterOwnedPrefixWritten() throws Exception {
        ByteBuffer b=buffer("cd"), c=buffer("ef");
        WriteBuffer buf=new WriteBuffer(3).add(buffer("ab"));
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(16));
        assert !buf.write(ch.bytesToWrite(0));
        buf.add(b, c);

        // Consume the owned prefix and partially consume the first borrowed buffer.
        assert !buf.write(ch.bytesToWrite(3));
        b.putShort(0, (short)0);
        c.putShort(0, (short)0);
        assert buf.write(ch.bytesToWrite(3));
        assert buf.size() == 0;

        // Emptying the queue must reset the copied prefix for subsequent writes.
        ByteBuffer d=buffer("gh");
        buf.add(d);
        assert !buf.write(ch.bytesToWrite(0));
        d.putShort(0, (short)0);
        assert buf.write(ch.bytesToWrite(2));
        assertRecorded(ch, "abcdefgh");
    }

    public void testPendingConnection() throws Exception {
        ByteBuffer data=buffer("abc");
        WriteBuffer buf=new WriteBuffer(1).add(data);
        MockSocketChannel pending=new MockSocketChannel() {
            @Override
            public long write(ByteBuffer[] srcs, int offset, int length) {
                throw new NotYetConnectedException();
            }
        };
        assert !buf.write(pending);
        assert buf.size() == 1 && buf.remaining() == 3;

        data.put(0, (byte)0);
        MockSocketChannel ch=new MockSocketChannel().recorder(ByteBuffer.allocate(3));
        assert buf.write(ch.bytesToWrite(3));
        assertRecorded(ch, "abc");
    }

    public void testFailedWrite() throws Exception {
        WriteBuffer buf=new WriteBuffer(1).add(buffer("abc"));
        IOException failure=new IOException("write failed");
        MockSocketChannel ch=new MockSocketChannel() {
            @Override
            public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
                throw failure;
            }
        };
        try {
            buf.write(ch);
            assert false : "expected IOException";
        }
        catch(IOException ex) {
            assert ex == failure;
        }
        assert buf.size() == 1 && buf.remaining() == 3;
    }

    protected static ByteBuffer buffer(String s) {
        return ByteBuffer.wrap(s.getBytes(StandardCharsets.US_ASCII));
    }

    protected static void assertRecorded(MockSocketChannel ch, String expected) {
        assert ch.recorder().flip().equals(buffer(expected));
    }

    protected static class RecordingChannel extends MockSocketChannel {
        protected ByteBuffer[] last_buffers;

        @Override
        public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
            last_buffers=Arrays.copyOfRange(srcs, offset, offset+length);
            return super.write(srcs, offset, length);
        }
    }
}
