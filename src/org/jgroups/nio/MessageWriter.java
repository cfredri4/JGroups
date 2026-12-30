package org.jgroups.nio;

import org.jgroups.blocks.cs.Connection;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.GatheringByteChannel;
import java.nio.channels.NotYetConnectedException;

/**
 * Writes length-prefixed messages and raw buffers using gathering writes. New buffers are borrowed until written;
 * data remaining after a write is copied into a single reusable buffer, so callers may reuse their buffers when
 * a write method returns. Pending bytes are written before any newly submitted buffers.
 * <p>
 * The configured capacity limits the total number of queued bytes, including length prefixes. An empty queue
 * accepts a single larger message to avoid permanently dropping messages that exceed the capacity.
 * Write methods return whether the new data was accepted, not whether all data was written. If the new
 * data exceeds the available capacity, an attempt is made to flush queued bytes before rechecking capacity.
 * This class is not synchronized.
 * @author Christian Fredriksson
 * @since 5.5.9
 */
public class MessageWriter {
    private final GatheringByteChannel channel;
    private final int                  capacity;
    private final boolean              use_direct_memory;
    private final ByteBuffer           length_buf;
    private ByteBuffer                 pending; // owned data, in read mode (position: first unsent byte, limit: end)

    public MessageWriter(GatheringByteChannel channel, int capacity, boolean use_direct_memory) {
        if(capacity < 0)
            throw new IllegalArgumentException("capacity must be non-negative");
        this.channel=channel;
        this.capacity=capacity;
        this.use_direct_memory=use_direct_memory;
        length_buf=createBuffer(Integer.BYTES);
        pending=createBuffer(1024).limit(0);
    }

    public boolean isEmpty() {
        return !pending.hasRemaining();
    }

    /** Writes a length-prefixed message. Returns false if the message would exceed the available capacity. */
    public boolean writeMessage(ByteBuffer buf) throws IOException {
        if(buf == null) {
            flush();
            return false;
        }
        if(!tryMakeRoom(Integer.BYTES + buf.remaining()))
            return false;
        length_buf.clear().putInt(buf.remaining()).flip();
        write(length_buf, buf);
        return true;
    }

    /** Writes all payload buffers as a single length-prefixed message. Null buffers are skipped. */
    public boolean writeMessage(ByteBuffer[] buffers) throws IOException {
        if(buffers == null || buffers.length == 0) {
            flush();
            return true;
        }
        long length=0;
        int count=1; // length prefix
        for(ByteBuffer buf: buffers) {
            if(buf != null && buf.hasRemaining()) {
                length+=buf.remaining();
                count++;
            }
        }
        if(!tryMakeRoom(Integer.BYTES + length))
            return false;
        ByteBuffer[] bufs=new ByteBuffer[count];
        bufs[0]=length_buf.clear().putInt((int)length).flip();
        int index=1;
        for(ByteBuffer buf: buffers)
            if(buf != null && buf.hasRemaining())
                bufs[index++]=buf;
        write(bufs);
        return true;
    }

    /** Writes bytes without a length prefix (e.g. the initial peer address). */
    public boolean writeRaw(ByteBuffer buf) throws IOException {
        if(buf == null) {
            flush();
            return false;
        }
        if(!buf.hasRemaining()) {
            flush();
            return true;
        }
        if(!tryMakeRoom(buf.remaining()))
            return false;
        write(buf);
        return true;
    }

    /** Writes the graceful-close marker without any payload. */
    public boolean writeGracefulClose() throws IOException {
        return writeRaw(length_buf.clear().putInt(Connection.GRACEFUL_CLOSE).flip());
    }

    /** Writes previously queued bytes. Returns true if no data remains. */
    public boolean flush() throws IOException {
        if(!isEmpty())
            write();
        return isEmpty();
    }

    /** Checks for available send-queue capacity, trying to flush pending bytes if necessary. */
    private boolean tryMakeRoom(long bytes) throws IOException {
        if(hasCapacity(bytes))
            return true;
        flush();
        return hasCapacity(bytes);
    }

    /** Checks whether additional bytes (including framing) can be queued without modifying the queue. */
    private boolean hasCapacity(long bytes) {
        int remaining=pending.remaining();
        return bytes >= 0 && bytes <= Integer.MAX_VALUE-remaining
          && (remaining == 0 || remaining + bytes <= capacity);
    }

    private ByteBuffer createBuffer(int size) {
        return use_direct_memory? ByteBuffer.allocateDirect(size) : ByteBuffer.allocate(size);
    }

    /** Writes pending bytes followed by newly submitted buffers, copying any newly unwritten data. */
    private void write(ByteBuffer... buffers) throws IOException {
        try {
            if(buffers.length == 0)
                channel.write(pending);
            else if(isEmpty())
                channel.write(buffers);
            else {
                ByteBuffer[] bufs=new ByteBuffer[buffers.length+1];
                bufs[0]=pending;
                System.arraycopy(buffers, 0, bufs, 1, buffers.length);
                channel.write(bufs);
            }
        }
        catch(NotYetConnectedException ignored) {
            // Queue writes while the connection is pending.
        }
        finally {
            copy(buffers);
        }
    }

    /** Appends only newly borrowed unwritten data to the reusable owned buffer. */
    private void copy(ByteBuffer[] buffers) {
        if(isEmpty())
            pending.clear().limit(0);
        int length=0;
        for(ByteBuffer buf: buffers)
            length=Math.addExact(length, buf.remaining());
        if(length == 0)
            return;

        makeSpace(length);
        int end=pending.limit();
        pending.limit(end + length);
        for(ByteBuffer buf: buffers) {
            int len=buf.remaining();
            pending.put(end, buf, buf.position(), len);
            end+=len;
        }
    }

    /** Makes room at the end of the pending buffer, compacting or growing it when necessary. */
    private void makeSpace(int length) {
        if(pending.capacity()-pending.limit() >= length)
            return;
        int required=Math.addExact(pending.remaining(), length);
        if(required <= pending.capacity())
            pending.compact().flip();
        else {
            int new_capacity=(int)Math.min(Integer.MAX_VALUE, Math.max(required, (long)pending.capacity()*2));
            pending=createBuffer(new_capacity).put(pending).flip();
        }
    }

    @Override
    public String toString() {
        return String.format("[rem=%d max=%d allocated=%d]", pending.remaining(), capacity, pending.capacity());
    }
}
