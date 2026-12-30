package org.jgroups.tests;

import org.jgroups.Global;
import org.jgroups.blocks.cs.Connection;
import org.jgroups.nio.MessageReader;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ReadableByteChannel;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 
 * @author Christian Fredriksson
 * @since 5.5.3
 */
@Test(groups=Global.FUNCTIONAL)
public class MessageReaderTest {
    protected ByteBuffer buf1;
    protected ByteBuffer buf2;
    protected ByteBuffer buf3;

    @BeforeMethod protected void setup() {
        buf1 = ByteBuffer.wrap("hello world".getBytes());
        buf2 = ByteBuffer.wrap(" from Bela".getBytes());
        buf3 = ByteBuffer.wrap("foo".getBytes());
    }

    public void testRead() throws Exception {
        byte[] data = "hello world".getBytes();
        MockSocketChannel ch = new MockSocketChannel()
                .bytesToRead(ByteBuffer.allocate(Global.INT_SIZE + data.length).putInt(data.length).put(data).flip());

        MessageReader bufs = new MessageReader(ch, 1024, true, null);
        ByteBuffer b = bufs.readMessage();
        System.out.println("b = " + b);
        assert b != null;
        assert Arrays.equals(data, array(b));
    }

    public void testPartialRead() throws Exception {
        byte[] tmp = "hello world".getBytes();
        ByteBuffer data = ByteBuffer.allocate(Global.INT_SIZE + tmp.length).putInt(tmp.length).put(tmp);
        data.flip().limit(2); // read only the first 2 bytes of the length

        MockSocketChannel ch = new MockSocketChannel().bytesToRead(data);
        MessageReader bufs = new MessageReader(ch, 1024, true, null);
        ByteBuffer rc = bufs.readMessage();
        assert rc == null;

        data.limit(8); // we can now read the remaining 2 bytes to complete the length, plus 4 bytes into the data
        rc = bufs.readMessage();
        assert rc == null;

        data.limit(14); // this will still not allow the read to complete
        rc = bufs.readMessage();
        assert rc == null;

        data.limit(15); // this will still not allow the read to complete
        rc = bufs.readMessage();
        assert rc != null;
        System.out.println("rc = " + rc);
        assert Arrays.equals(tmp, array(rc));
    }

    public void testEof() throws Exception {
        byte[] data = {'B', 'e', 'l', 'a'}; // -1 == EOF
        MockSocketChannel ch = new MockSocketChannel()
                .bytesToRead(ByteBuffer.allocate(Global.INT_SIZE + data.length).putInt(data.length).put(data).flip());
        MessageReader bufs = new MessageReader(ch, 1024, true, null);
        ByteBuffer buf = bufs.readMessage();
        assert buf != null;
        assert buf.limit() == data.length;
        ch.doClose();

        try {
            buf = bufs.readMessage();
            assert false : "read() should have thrown an EOFException";
        } catch (EOFException eof) {
            System.out.printf("received exception as expected: %s\n", eof);
        }
    }

    public void testReadLength() throws Exception {
        byte[] tmp = "hello world".getBytes();
        ByteBuffer data = ByteBuffer.allocate(Global.INT_SIZE + tmp.length).putInt(tmp.length).put(tmp);
        data.flip().limit(4); // read the entire length
        MockSocketChannel ch = new MockSocketChannel().bytesToRead(data);
        MessageReader bufs = new MessageReader(ch, 1024, true, null);
        ByteBuffer buf = bufs.readMessage();
        assert buf == null;

        data.limit(8); // allow for some more data to be read...
        buf = bufs.readMessage();
        assert buf == null;

        data.limit(data.capacity()); // read all data
        buf = bufs.readMessage();
        assert buf != null;
    }

    public void testReadWithBufferExpansion() throws Exception {
        byte[] data = new byte[20];
        for(int i=0; i < data.length; i++)
            data[i]=(byte)i;
        MockSocketChannel ch = new MockSocketChannel()
          .bytesToRead(ByteBuffer.allocate(Global.INT_SIZE + data.length).putInt(data.length).put(data).flip());

        MessageReader bufs = new MessageReader(ch, 16, false, null);
        ByteBuffer b = bufs.readMessage();
        System.out.println("b = " + b);
        assert b != null;
        assert Arrays.equals(data, array(b));
    }

    public void testReadRawAndMessage() throws Exception {
        byte[] raw = {1, 2, 3, 4, 5, 6, 7};
        byte[] payload = {8, 9};
        ByteBuffer data = ByteBuffer.allocate(raw.length + Integer.BYTES + payload.length)
                .put(raw).putInt(payload.length).put(payload).flip().limit(2);
        MockSocketChannel ch = new MockSocketChannel().bytesToRead(data);
        MessageReader reader = new MessageReader(ch, 16, false, null);
        assert reader.readRaw(3) == null;
        data.limit(5);
        assert Arrays.equals(array(reader.readRaw(3)), Arrays.copyOfRange(raw, 0, 3));
        assert reader.readRaw(4) == null;
        data.limit(data.capacity());
        assert Arrays.equals(array(reader.readRaw(4)), Arrays.copyOfRange(raw, 3, 7));
        assert !data.hasRemaining(); // the following message has already been read from the channel
        assert Arrays.equals(array(reader.readMessage()), payload);
    }

    public void testReadRawCompactionAndExpansion() throws Exception {
        byte[] data = new byte[24];
        for (int i = 0; i < data.length; i++)
            data[i] = (byte)i;
        MockSocketChannel ch = new MockSocketChannel().bytesToRead(data);
        MessageReader reader = new MessageReader(ch, 8, false, null);
        assert Arrays.equals(array(reader.readRaw(6)), Arrays.copyOfRange(data, 0, 6));
        assert Arrays.equals(array(reader.readRaw(7)), Arrays.copyOfRange(data, 6, 13)); // compaction
        assert Arrays.equals(array(reader.readRaw(11)), Arrays.copyOfRange(data, 13, 24)); // growth
    }

    public void testGracefulCloseCallback() throws Exception {
        ByteBuffer data = ByteBuffer.allocate(Integer.BYTES).putInt(Connection.GRACEFUL_CLOSE).flip().limit(2);
        MockSocketChannel ch = new MockSocketChannel().bytesToRead(data);
        AtomicInteger closed = new AtomicInteger();
        MessageReader reader = new MessageReader(ch, 16, false, closed::incrementAndGet);
        assert reader.readMessage() == null;
        assert closed.get() == 0;
        data.limit(data.capacity());
        assert reader.readMessage() == null;
        assert closed.get() == 1;
        assert reader.readMessage() == null;
        assert closed.get() == 1;
    }

    public void testGracefulCloseWithoutCallback() throws Exception {
        ByteBuffer data = ByteBuffer.allocate(Integer.BYTES).putInt(Connection.GRACEFUL_CLOSE).flip();
        MockSocketChannel ch = new MockSocketChannel().bytesToRead(data);
        MessageReader reader = new MessageReader(ch, 16, false, null);
        assert reader.readMessage() == null;
        assert !data.hasRemaining();
    }

    public void testReadableByteChannel() throws Exception {
        byte[] data = ByteBuffer.allocate(2 * Integer.BYTES + 6)
                .putInt(2).put(new byte[]{1, 2}).putInt(4).put(new byte[]{3, 4, 5, 6}).array();
        try (ReadableByteChannel ch = Channels.newChannel(new ByteArrayInputStream(data))) {
            MessageReader reader = new MessageReader(ch, 16, false, null).maxLength(3);
            assert Arrays.equals(array(reader.readMessage()), new byte[]{1, 2});
            try {
                reader.readMessage();
                assert false : "expected max_length exception";
            } catch (IllegalStateException expected) {
                assert expected.getMessage().contains("max accepted length");
            }
        }
    }

    private static byte[] array(ByteBuffer buffer) {
        byte[] array = new byte[buffer.remaining()];
        buffer.get(array);
        return array;
    }
}
