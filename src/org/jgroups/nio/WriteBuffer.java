package org.jgroups.nio;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.GatheringByteChannel;
import java.nio.channels.NotYetConnectedException;
import java.util.Arrays;

/**
 * Fixed-capacity queue of buffers for gathering writes. Fully written buffers are discarded and the remaining
 * buffers are moved to the beginning of the array when space is needed. A group of buffers is either added as a
 * whole or dropped if there is insufficient capacity.
 * <p>
 * Buffers are borrowed from the caller until written. Any data remaining after a write is copied once, so the
 * caller may reuse its buffers when {@link #write(GatheringByteChannel)} returns. This class is not synchronized.
 * @since 5.6.0
 */
public class WriteBuffer {
    private final ByteBuffer[] bufs;
    private int                position;     // first pending buffer
    private int                limit;        // one past the last pending buffer
    private int                copied_until; // exclusive end of the already copied prefix

    public WriteBuffer(int capacity) {
        if(capacity <= 0)
            throw new IllegalArgumentException("capacity must be positive");
        bufs=new ByteBuffer[capacity];
    }

    /** Number of pending buffers */
    public int size() {
        return limit-position;
    }

    /** Number of bytes remaining to be written */
    public int remaining() {
        int remaining=0;
        for(int i=position; i < limit; i++)
            remaining+=bufs[i].remaining();
        return remaining;
    }

    /** Makes room for the given number of additional buffers, if possible */
    public boolean ensureCapacity(int num) {
        if(num < 0 || num > bufs.length-size())
            return false;
        if(num > bufs.length-limit)
            compact();
        return true;
    }

    public WriteBuffer add(ByteBuffer buf) {
        return add(false, buf);
    }

    public WriteBuffer add(ByteBuffer... buffers) {
        return add(false, buffers);
    }

    /** Adds a buffer. The space check can be skipped after a successful {@link #ensureCapacity(int)}. */
    public WriteBuffer add(boolean skip_space_check, ByteBuffer buf) {
        if(buf != null && (skip_space_check || ensureCapacity(1)))
            bufs[limit++]=buf;
        return this;
    }

    /** Adds all buffers, or none if the capacity would be exceeded. Null buffers are skipped. */
    public WriteBuffer add(boolean skip_space_check, ByteBuffer... buffers) {
        if(buffers != null && (skip_space_check || ensureCapacity(buffers.length))) {
            for(ByteBuffer buf: buffers)
                if(buf != null)
                    bufs[limit++]=buf;
        }
        return this;
    }

    /**
     * Performs a gathering write and discards fully written buffers.
     * @return true if no data remains, false on a partial write or if the connection is still pending
     * @throws IOException if the write failed
     */
    public boolean write(GatheringByteChannel ch) throws IOException {
        if(size() == 0)
            return true;
        try {
            ch.write(bufs, position, size());
        }
        catch(NotYetConnectedException ignored) {
            // Queue writes while the connection is pending.
        }
        finally {
            while(position < limit && !bufs[position].hasRemaining())
                bufs[position++]=null;
            if(position == limit)
                position=limit=copied_until=0;
        }
        if(position < limit)
            copy();
        return position == limit;
    }

    /**
     * Copies pending borrowed buffers so the caller can reuse them. Previously copied buffers remain owned by
     * this queue and are not copied again, even if a subsequent write only writes part of their remaining data.
     */
    private void copy() {
        copied_until=Math.max(position, copied_until);
        while(copied_until < limit) {
            ByteBuffer buf=bufs[copied_until];
            bufs[copied_until]=ByteBuffer.allocate(buf.remaining()).put(buf.duplicate()).flip();
            copied_until++;
        }
    }

    private void compact() {
        int size=size();
        System.arraycopy(bufs, position, bufs, 0, size);
        Arrays.fill(bufs, size, limit, null);
        copied_until=Math.max(0, copied_until-position);
        position=0;
        limit=size;
    }

    @Override
    public String toString() {
        return String.format("[%d bufs pos=%d lim=%d cap=%d rem=%d]", size(), position, limit, bufs.length, remaining());
    }
}
