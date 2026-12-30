package org.jgroups.tests;

import org.jgroups.Global;
import org.jgroups.blocks.cs.Connection;
import org.jgroups.blocks.cs.NioBaseServer;
import org.jgroups.blocks.cs.NioConnection;
import org.jgroups.nio.MessageWriter;
import org.jgroups.protocols.TCP_NIO2;
import org.testng.annotations.Test;

import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.channels.NotYetConnectedException;
import java.nio.channels.SelectionKey;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

@Test(groups=Global.FUNCTIONAL)
public class MessageWriterTest {

    public void testWriteAndReuse() throws Exception {
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(16));
        MessageWriter buf=new MessageWriter(ch, 4, false);
        ByteBuffer a=buffer("ab"), b=buffer("cd");
        assert buf.isEmpty();
        ch.bytesToWrite(2);
        assert buf.writeRaw(a) && buf.isEmpty();
        assert ch.last_buffers.length == 1 && ch.last_buffers[0] == a;
        ch.bytesToWrite(2);
        assert buf.writeRaw(b) && buf.isEmpty();
        assert ch.last_buffers.length == 1 && ch.last_buffers[0] == b;

        ch.bytesToWrite(4);
        assert buf.writeRaw(buffer("efgh")) && buf.isEmpty();
        assert buf.flush();
        assertRecorded(ch, "abcdefgh");
    }

    public void testPartialWriteAndCapacity() throws Exception {
        MockSocketChannel ch=new MockSocketChannel().recorder(ByteBuffer.allocate(16));
        MessageWriter buf=new MessageWriter(ch, 6, false);
        assert buf.writeRaw(buffer("abcdef"));
        assert !buf.isEmpty();
        assert !buf.writeMessage(new ByteBuffer[]{buffer("discard"), buffer("also discard")});

        ch.bytesToWrite(3);
        assert buf.writeRaw(buffer("ghi")); // flush makes room for 3 bytes without draining the queue
        assert !buf.isEmpty();
        ch.bytesToWrite(2);
        assert !buf.writeRaw(buffer("discard")); // not enough room, even after flushing
        assert !buf.isEmpty();
        ch.bytesToWrite(4);
        assert buf.writeRaw(buffer("jklm")); // flush empties the queue
        assert !buf.isEmpty();
        ch.bytesToWrite(4);
        assert buf.flush();
        assertRecorded(ch, "abcdefghijklm");
    }

    public void testCopyOnlyOnce() throws Exception {
        testCopyOnlyOnce(false);
        testCopyOnlyOnce(true);
    }

    protected void testCopyOnlyOnce(boolean use_direct_memory) throws Exception {
        ByteBuffer a=buffer("abcd");
        ByteBuffer direct=ByteBuffer.allocateDirect(6).put(buffer("XefghY")).flip();
        ByteBuffer b=direct.position(1).limit(5).asReadOnlyBuffer();
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(16));
        MessageWriter buf=new MessageWriter(ch, 8, use_direct_memory);

        ch.bytesToWrite(2);
        assert buf.writeRaw(a);
        ch.bytesToWrite(0);
        assert buf.writeRaw(b);
        assert a.position() == 2 && b.position() == 1; // copying does not advance source positions
        assert !buf.flush();
        assert ch.last_buffers.length == 1;
        ByteBuffer copy=ch.last_buffers[0];
        assert copy != a && copy != b;
        assert copy.isDirect() == use_direct_memory && copy.remaining() == 6;

        // Both the original heap buffer and direct backing storage may now be reused.
        a.putInt(0, 0);
        direct.putInt(1, 0);
        assert !buf.flush();
        assert ch.last_buffers[0] == copy;
        ch.bytesToWrite(1);
        assert !buf.flush();
        ch.bytesToWrite(0);
        assert !buf.flush();
        assert ch.last_buffers[0] == copy;
        ch.bytesToWrite(5);
        assert buf.flush();
        assertRecorded(ch, "abcdefgh");
    }

    public void testCopyAfterCompaction() throws Exception {
        byte[] first=new byte[900], second=new byte[300];
        Arrays.fill(first, (byte)1);
        Arrays.fill(second, (byte)2);
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(1200));
        MessageWriter buf=new MessageWriter(ch, 2048, false);
        assert buf.writeRaw(ByteBuffer.wrap(first));
        assert !buf.flush();
        ByteBuffer copy=ch.last_buffers[0];
        Arrays.fill(first, (byte)0);
        assert copy.capacity() == 1024;
        ch.bytesToWrite(800);
        assert !buf.flush();
        assert copy.position() == 800 && copy.remaining() == 100;

        // Not enough tail room, but existing pending storage has enough space after compaction.
        ch.bytesToWrite(0);
        assert buf.writeRaw(ByteBuffer.wrap(second));
        Arrays.fill(second, (byte)0);
        assert !buf.flush();
        assert ch.last_buffers.length == 1 && ch.last_buffers[0] == copy;
        assert copy.position() == 0 && copy.remaining() == 400 && copy.capacity() == 1024;
        ch.bytesToWrite(400);
        assert buf.flush();
        assertRecordedBytes(ch, 900, 300, 0);
    }

    public void testGrowthAndReuse() throws Exception {
        byte[] first=new byte[900], second=new byte[500], third=new byte[32];
        Arrays.fill(first, (byte)1);
        Arrays.fill(second, (byte)2);
        Arrays.fill(third, (byte)3);
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(1432));
        MessageWriter buf=new MessageWriter(ch, 4096, true);
        assert buf.writeRaw(ByteBuffer.wrap(first));
        assert !buf.flush();
        ByteBuffer old=ch.last_buffers[0];
        assert old.capacity() == 1024;
        assert buf.writeRaw(ByteBuffer.wrap(second));
        Arrays.fill(first, (byte)0);
        Arrays.fill(second, (byte)0);
        assert !buf.flush();
        ByteBuffer grown=ch.last_buffers[0];
        assert ch.last_buffers.length == 1 && grown != old && grown.isDirect();
        assert grown.capacity() == 2048 && grown.remaining() == 1400;
        ch.bytesToWrite(1400);
        assert buf.flush();
        assert buf.isEmpty();

        ch.bytesToWrite(0);
        assert buf.writeRaw(ByteBuffer.wrap(third));
        Arrays.fill(third, (byte)0);
        assert !buf.flush();
        assert ch.last_buffers[0] == grown && grown.capacity() == 2048;
        ch.bytesToWrite(32);
        assert buf.flush();
        assertRecordedBytes(ch, 900, 500, 32);
    }

    public void testCopyAfterOwnedPrefixWritten() throws Exception {
        ByteBuffer b=buffer("cdef");
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(16));
        MessageWriter buf=new MessageWriter(ch, 6, false);
        assert buf.writeRaw(buffer("ab"));

        // Consume the owned prefix and partially consume the borrowed buffer.
        ch.bytesToWrite(3);
        assert buf.writeRaw(b) && !buf.isEmpty();
        b.putInt(0, 0);
        ch.bytesToWrite(3);
        assert buf.flush();
        assert buf.isEmpty();
        assertRecorded(ch, "abcdef");
    }

    public void testPendingConnection() throws Exception {
        ByteBuffer data=buffer("abc");
        class PendingChannel extends MockSocketChannel {
            boolean pending=true;

            @Override
            public int write(ByteBuffer src) throws IOException {
                if(pending)
                    throw new NotYetConnectedException();
                return super.write(src);
            }

            @Override
            public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
                if(pending)
                    throw new NotYetConnectedException();
                return super.write(srcs, offset, length);
            }
        }
        PendingChannel ch=new PendingChannel();
        ch.recorder(ByteBuffer.allocate(3));
        MessageWriter buf=new MessageWriter(ch, 3, false);
        assert buf.writeRaw(data);
        assert !buf.isEmpty() && !buf.writeRaw(buffer("x"));

        data.put(0, (byte)0);
        ch.pending=false;
        ch.bytesToWrite(3);
        assert buf.flush();
        assertRecorded(ch, "abc");
    }

    public void testFailedWrite() throws Exception {
        IOException failure=new IOException("write failed");
        class FailingChannel extends MockSocketChannel {
            boolean fail=true;

            @Override
            public int write(ByteBuffer src) throws IOException {
                if(fail)
                    throw failure;
                return super.write(src);
            }

            @Override
            public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
                if(fail)
                    throw failure;
                return super.write(srcs, offset, length);
            }
        }
        FailingChannel ch=new FailingChannel();
        ch.recorder(ByteBuffer.allocate(3));
        MessageWriter buf=new MessageWriter(ch, 3, false);
        ByteBuffer data=buffer("abc");
        try {
            buf.writeRaw(data);
            assert false : "expected IOException";
        }
        catch(IOException ex) {
            assert ex == failure;
        }
        // Even after a write failure the writer must not retain caller-owned buffers.
        data.put(0, (byte)0);
        ch.fail=false;
        ch.bytesToWrite(3);
        assert !buf.isEmpty() && buf.flush();
        assertRecorded(ch, "abc");
    }

    public void testMessageFraming() throws Exception {
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(32));
        MessageWriter writer=new MessageWriter(ch, 21, true);
        assert writer.writeRaw(buffer("peer"));
        ch.bytesToWrite(6);
        assert writer.writeMessage(buffer("abc")); // partial first length prefix
        ch.bytesToWrite(0);
        assert writer.writeMessage(new ByteBuffer[]{buffer("d"), buffer("e")});
        assert writer.writeGracefulClose();
        assert !writer.writeMessage(buffer("discard"));
        assert !writer.flush();
        assert ch.last_buffers.length == 1 && ch.last_buffers[0].isDirect();
        ch.bytesToWrite(32);
        assert writer.flush();
        ByteBuffer actual=ch.recorder().flip();
        ByteBuffer expected=ByteBuffer.allocate(21).put(buffer("peer")).putInt(3).put(buffer("abc"))
          .putInt(2).put(buffer("de")).putInt(Connection.GRACEFUL_CLOSE).flip();
        assert actual.equals(expected);
    }

    public void testLengthBufferReuseAfterPartialWrite() throws Exception {
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(16));
        MessageWriter writer=new MessageWriter(ch, 16, false);
        ch.bytesToWrite(1);
        assert writer.writeMessage(buffer("a")); // prefix must be copied before being reused
        ByteBuffer prefix=ch.last_buffers[0];
        ch.bytesToWrite(16);
        assert writer.writeMessage(buffer("bc")) && writer.isEmpty();
        assert ch.last_buffers[1] == prefix;
        ByteBuffer expected=ByteBuffer.allocate(11).putInt(1).put(buffer("a")).putInt(2).put(buffer("bc")).flip();
        assert ch.recorder().flip().equals(expected);
    }

    public void testOversizedMessage() throws Exception {
        MockSocketChannel ch=new MockSocketChannel().recorder(ByteBuffer.allocate(32));
        MessageWriter writer=new MessageWriter(ch, 8, false);
        ch.bytesToWrite(1);
        assert writer.writeMessage(buffer("abcdefgh")); // a 12-byte frame is accepted when empty
        ch.bytesToWrite(0);
        assert !writer.writeMessage(buffer("x"));
        ch.bytesToWrite(8);
        assert writer.writeMessage(buffer("x")); // 3 + 5 == 8 bytes after flushing
        ch.bytesToWrite(0);
        assert !writer.writeMessage(buffer("y"));
        ch.bytesToWrite(8);
        assert writer.flush();
        ByteBuffer expected=ByteBuffer.allocate(17).putInt(8).put(buffer("abcdefgh"))
          .putInt(1).put(buffer("x")).flip();
        assert ch.recorder().flip().equals(expected);
    }

    public void testZeroCapacity() throws Exception {
        MockSocketChannel ch=new MockSocketChannel().recorder(ByteBuffer.allocate(16));
        MessageWriter writer=new MessageWriter(ch, 0, false);
        ch.bytesToWrite(1);
        assert writer.writeMessage(buffer("abc"));
        ch.bytesToWrite(1);
        assert !writer.writeMessage(buffer("d")); // still pending after the flush
        ch.bytesToWrite(5);
        assert writer.writeMessage(buffer("d")); // accepted once the queue is empty
        ch.bytesToWrite(5);
        assert writer.flush();
        ByteBuffer expected=ByteBuffer.allocate(12).putInt(3).put(buffer("abc")).putInt(1).put(buffer("d")).flip();
        assert ch.recorder().flip().equals(expected);
    }

    public void testGatheringWrite() throws Exception {
        ByteBuffer[] data=new ByteBuffer[32];
        ByteBuffer expected=ByteBuffer.allocate(36).putInt(data.length);
        for(int i=0; i < data.length; i++) {
            data[i]=ByteBuffer.wrap(new byte[]{(byte)i});
            expected.put((byte)i);
        }
        RecordingChannel ch=new RecordingChannel();
        ch.recorder(ByteBuffer.allocate(36));
        MessageWriter writer=new MessageWriter(ch, 100, false);
        ch.bytesToWrite(36);
        assert writer.writeMessage(data) && writer.isEmpty();
        assert ch.last_buffers.length == data.length+1;
        for(int i=0; i < data.length; i++)
            assert ch.last_buffers[i+1] == data[i];
        assert ch.recorder().flip().equals(expected.flip());
    }

    public void testConnectionWrites() throws Exception {
        MockSocketChannel ch=new MockSocketChannel().recorder(ByteBuffer.allocate(27));
        NioBaseServer server=new NioBaseServer(null, null, 0) {};
        server.usePeerConnections(true);
        server.sendBufferBytes(8);
        class TestConnection extends NioConnection {
            int interest_ops;

            TestConnection(MockSocketChannel channel, NioBaseServer srv) throws Exception {
                super(channel, srv);
            }

            @Override
            protected void setSocketParameters(Socket sock) {}

            @Override
            public synchronized void registerSelectionKey(int ops) {interest_ops|=ops;}

            @Override
            public synchronized void clearSelectionKey(int ops) {interest_ops&=~ops;}
        }
        TestConnection conn=new TestConnection(ch, server);
        ch.bytesToWrite(1);
        conn.send(buffer("abc"));
        assert conn.numPartialWrites() == 1 && conn.numDrops() == 0;
        assert (conn.interest_ops & SelectionKey.OP_WRITE) != 0;

        ch.bytesToWrite(6);
        conn.send(buffer("x")); // flushing the queue makes room for the new message
        assert conn.numPartialWrites() == 2 && conn.numDrops() == 0;
        assert (conn.interest_ops & SelectionKey.OP_WRITE) != 0;

        ch.bytesToWrite(0);
        conn.send(buffer("y")); // still no room after flushing
        assert conn.numPartialWrites() == 3 && conn.numDrops() == 1;
        assert (conn.interest_ops & SelectionKey.OP_WRITE) != 0;

        ch.bytesToWrite(5);
        conn.send(new ByteBuffer[]{buffer("d"), buffer("e")}); // accepted after flushing
        assert conn.numPartialWrites() == 4 && conn.numDrops() == 1;
        assert (conn.interest_ops & SelectionKey.OP_WRITE) != 0;
        ch.bytesToWrite(6);
        conn.flush();
        assert (conn.interest_ops & SelectionKey.OP_WRITE) == 0;

        ch.bytesToWrite(0);
        conn.send(buffer("f"));
        ch.bytesToWrite(9);
        conn.close(true); // makes room for the graceful-close marker by flushing the pending frame
        assert conn.isClosed() && conn.numDrops() == 1;
        ByteBuffer expected=ByteBuffer.allocate(27).putInt(3).put(buffer("abc")).putInt(1).put(buffer("x"))
          .putInt(2).put(buffer("de")).putInt(1).put(buffer("f")).putInt(Connection.GRACEFUL_CLOSE).flip();
        assert ch.recorder().flip().equals(expected);
    }

    @SuppressWarnings("deprecation")
    public void testSendBufferConfiguration() {
        TCP_NIO2 protocol=new TCP_NIO2();
        assert protocol.getSendBufferBytes() == 8 * 64 * 1024;
        protocol.setSendBufferBytes(1024).setMaxSendBuffers(1);
        assert protocol.getSendBufferBytes() == 1024 && protocol.getMaxSendBuffers() == 10;
        NioBaseServer server=new NioBaseServer(null, null, 0) {};
        assert server.sendBufferBytes() == 8 * 64 * 1024;
        server.sendBufferBytes(1024).maxSendBuffers(1);
        assert server.sendBufferBytes() == 1024 && server.maxSendBuffers() == 12;
    }

    protected static ByteBuffer buffer(String s) {
        return ByteBuffer.wrap(s.getBytes(StandardCharsets.US_ASCII));
    }

    protected static void assertRecorded(MockSocketChannel ch, String expected) {
        assert ch.recorder().flip().equals(buffer(expected));
    }

    protected static void assertRecordedBytes(MockSocketChannel ch, int first, int second, int third) {
        ByteBuffer actual=ch.recorder().flip();
        assert actual.remaining() == first+second+third;
        for(int i=0; i < first; i++)
            assert actual.get() == 1;
        for(int i=0; i < second; i++)
            assert actual.get() == 2;
        for(int i=0; i < third; i++)
            assert actual.get() == 3;
    }

    protected static class RecordingChannel extends MockSocketChannel {
        protected ByteBuffer[] last_buffers;

        @Override
        public int write(ByteBuffer src) throws IOException {
            last_buffers=new ByteBuffer[]{src};
            return super.write(src);
        }

        @Override
        public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
            last_buffers=Arrays.copyOfRange(srcs, offset, offset+length);
            return super.write(srcs, offset, length);
        }
    }
}
