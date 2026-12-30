package org.jgroups.nio;

import org.jgroups.blocks.cs.Connection;
import org.jgroups.util.Util;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;

/**
 * Class for reading length-prefixed messages and raw bytes from a channel.
 * We have an internal buffer which is compacted and grown as needed.
 * We have a separate reader index, and buffer.position() is used as the writer index; this is similar to Netty ByteBuf.
 * The limit is not used and always same as capacity.
 * 
 * @author Christian Fredriksson
 * @since 5.5.3
 */
public class MessageReader {
    private final ReadableByteChannel channel;
    private ByteBuffer                buffer;
    private int                       readerIndex;
    protected int                     max_length; // max number of bytes to read (JGRP-2523)
    private final Runnable            on_graceful_close;


    public MessageReader(ReadableByteChannel channel, int initial_buf_size, boolean use_direct_buffers, Runnable on_graceful_close) {
        this.channel = channel;
        this.on_graceful_close = on_graceful_close;
        buffer = use_direct_buffers? ByteBuffer.allocateDirect(initial_buf_size) : ByteBuffer.allocate(initial_buf_size);
    }

    /**
     * Reads length prefixed messages from a channel.
     * @return The buffer (position is 0 and limit is length), or null if not all data could be read.
     */
    public ByteBuffer readMessage() throws IOException {
        if (readerIndex + Integer.BYTES > buffer.position()) {
            // We don't have length yet

            if (readerIndex + Integer.BYTES > buffer.capacity()) {
                // Ensure buffer fits at least length
                makeSpace(Integer.BYTES);
            }

            // Read as much data as possible
            fillBuffer();

            if (readerIndex + Integer.BYTES > buffer.position()) // Did not even get length
                return null;
        }

        // We have at least length
        int length = getLength();
        if(length == Connection.GRACEFUL_CLOSE) {
            readerIndex+=Integer.BYTES;
            if(on_graceful_close != null)
                on_graceful_close.run();
            return null;
        }

        ByteBuffer message;
        // Check if we have a full message
        if ((message = tryGet(Integer.BYTES, length)) != null) {
            return message;
        }

        // Not enough data or buffer too small
        if (readerIndex + Integer.BYTES + length > buffer.capacity()) {
            // Ensure buffer fits entire message
            makeSpace(Integer.BYTES + length);
        }

        // Read as much data as possible
        fillBuffer();

        // Check if we have a full message now
        if ((message = tryGet(Integer.BYTES, length)) != null)
            return message;

        return null;
    }

    /**
     * Reads exactly {@code length} bytes without a length prefix, retaining any incomplete read and read-ahead data.
     * Like {@link #readMessage()}, the returned buffer is only valid until the next read.
     * @return The bytes, or null if not enough data is available yet
     * @since 5.5.9
     */
    public ByteBuffer readRaw(int length) throws IOException {
        if (length < 0)
            throw new IllegalArgumentException("length must be non-negative");
        if (length > buffer.position() - readerIndex) {
            if (length > buffer.capacity() - readerIndex)
                makeSpace(length);
            fillBuffer();
        }
        return tryGet(0, length);
    }

    private boolean fillBuffer() throws IOException {
        int bytesRead = channel.read(buffer);
        if (bytesRead == -1) {
            throw new EOFException();
        }
        return bytesRead > 0;
    }

    private int getLength() {
        int length = buffer.getInt(readerIndex);
        // Check max_length constraint
        if (max_length > 0 && length > max_length)
            throw new IllegalStateException(String.format("the length of a message (%s) is bigger than the " +
                    "max accepted length (%s): discarding the message",
                    Util.printBytes(length), Util.printBytes(max_length)));
        return length;
    }

    /**
     * Consumes a complete frame (prefix and payload), returning a view of only its payload.
     */
    private ByteBuffer tryGet(int prefix, int length) {
        if (length <= buffer.position() - readerIndex - prefix) {
            ByteBuffer message = buffer.slice(readerIndex + prefix, length);
            readerIndex += prefix + length;
            if (readerIndex == buffer.position()) {
                buffer.position(0);
                readerIndex = 0;
            }
            return message;
        }
        return null;
    }

    /**
     * Ensures the buffer will fit at least the total space either by compacting or allocating a bigger buffer.
     */
    private void makeSpace(int totalSpace) {
        buffer.limit(buffer.position());
        buffer.position(readerIndex);
        readerIndex = 0;
        if (totalSpace <= buffer.capacity()) {
            buffer.compact();
        } else {
            int newCapacity = Math.max(totalSpace, buffer.capacity() * 2);
            ByteBuffer newBuffer = buffer.isDirect()? ByteBuffer.allocateDirect(newCapacity) : ByteBuffer.allocate(newCapacity);
            newBuffer.put(buffer);
            buffer = newBuffer;
        }
    }

    public MessageReader maxLength(int max_length) {
        this.max_length = max_length;
        return this;
    }

    @Override
    public String toString() {
        return String.format("[readerIndex=%d writerIndex=%d capacity=%d remaining=%d]",
                             readerIndex, buffer.position(), buffer.capacity(), buffer.position() - readerIndex);
    }
}
