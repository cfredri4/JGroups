package org.jgroups.nio;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.GatheringByteChannel;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

import static javax.net.ssl.SSLEngineResult.HandshakeStatus.*;

/**
 * Non-blocking TLS over a SocketChannel. The caller registers the underlying channel with its selector and uses
 * {@link #needsRead()} and {@link #needsWrite(boolean)} to determine interest operations. A single record of pending
 * ciphertext is retained across partial writes; callers retain any application data not consumed by the engine.
 * Delegated tasks are submitted to the supplied executor and invoke the resume callback when the engine can be used again.
 */
public class TlsChannel implements ReadableByteChannel, GatheringByteChannel {
    protected static final ByteBuffer EMPTY=ByteBuffer.allocate(0);
    protected final SocketChannel     channel;
    protected final SSLEngine         engine;
    protected final Executor          executor;
    protected final Runnable          resume;
    protected final boolean           direct;
    protected final long              deadline;
    protected ByteBuffer              net_in;  // write mode
    protected ByteBuffer              net_out; // read mode
    protected ByteBuffer              app_in;  // read mode
    protected boolean                 started, handshake_complete, underflow;
    protected volatile boolean        task_pending;
    protected Throwable               task_failure; // published by task_pending

    public TlsChannel(SocketChannel channel, SSLEngine engine, boolean direct, Executor executor, Runnable resume,
                      int timeout) {
        this.channel=channel;
        this.engine=engine;
        this.direct=direct;
        this.executor=executor;
        this.resume=resume;
        deadline=timeout > 0? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout) : 0;
        net_in=allocate(engine.getSession().getPacketBufferSize());
        net_out=allocate(engine.getSession().getPacketBufferSize()).flip();
        app_in=allocate(engine.getSession().getApplicationBufferSize()).flip();
    }

    public synchronized void beginHandshake() throws IOException {
        if(started)
            return;
        engine.beginHandshake();
        started=true;
    }

    public synchronized boolean handshakeComplete() {return handshake_complete;}
    public long deadline()                          {return deadline;}
    public synchronized boolean hasPendingOutput()  {return net_out.hasRemaining();}
    @Override public boolean isOpen()                {return channel.isOpen();}

    public synchronized boolean needsRead() {
        if(!started || task_pending || !isOpen())
            return false;
        SSLEngineResult.HandshakeStatus status=engine.getHandshakeStatus();
        return status == NEED_UNWRAP || status == NEED_UNWRAP_AGAIN || status == NOT_HANDSHAKING;
    }

    public synchronized boolean needsWrite(boolean application_data) {
        if(!started || !isOpen())
            return false;
        if(net_out.hasRemaining())
            return true;
        if(task_pending)
            return false;
        SSLEngineResult.HandshakeStatus status=engine.getHandshakeStatus();
        return status == NEED_WRAP || application_data && status == NOT_HANDSHAKING && handshake_complete;
    }

    /** Whether flushing after a read can make progress, including tasks which do not require socket readiness. */
    public synchronized boolean needsFlush(boolean application_data) {
        return needsWrite(application_data) || started && isOpen() && !task_pending &&
          (task_failure != null || engine.getHandshakeStatus() == NEED_TASK);
    }

    /** Input left in memory may need processing even without another socket read event. */
    public synchronized boolean hasBufferedInput() {
        return needsRead() && (handshake_complete && app_in.hasRemaining() ||
          engine.getHandshakeStatus() == NEED_UNWRAP_AGAIN || !underflow && net_in.position() > 0);
    }

    /** Flushes ciphertext and drives outbound TLS control messages (even without application data). */
    public synchronized void flush() throws IOException {
        if(!started)
            return;
        checkTask();
        while(flushOutput() && !task_pending) {
            checkTask();
            switch(engine.getHandshakeStatus()) {
                case NEED_TASK:
                    runTasks();
                    return;
                case NEED_WRAP:
                    SSLEngineResult result=wrap(new ByteBuffer[]{EMPTY.duplicate()}, 0, 1);
                    if(!progress(result, NEED_WRAP))
                        throw new SSLException("TLS engine made no progress wrapping handshake data");
                    break;
                default:
                    return;
            }
        }
    }

    @Override
    public synchronized long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
        if(!isOpen())
            throw new ClosedChannelException();
        flush();
        long consumed=0;
        while(started && handshake_complete && !task_pending && !net_out.hasRemaining() &&
          engine.getHandshakeStatus() == NOT_HANDSHAKING && hasRemaining(srcs, offset, length)) {
            if(engine.isOutboundDone())
                throw new ClosedChannelException();
            SSLEngineResult result=wrap(srcs, offset, length);
            consumed+=result.bytesConsumed();
            flush();
            if(!progress(result, NOT_HANDSHAKING))
                break;
        }
        return consumed;
    }

    @Override public long write(ByteBuffer[] srcs) throws IOException {return write(srcs, 0, srcs.length);}
    @Override public int write(ByteBuffer src) throws IOException {return (int)write(new ByteBuffer[]{src}, 0, 1);}

    @Override
    public synchronized int read(ByteBuffer dst) throws IOException {
        if(!isOpen())
            throw new ClosedChannelException();
        checkTask();
        int start=dst.position();
        while(dst.hasRemaining()) {
            if(handshake_complete && app_in.hasRemaining()) {
                int len=Math.min(dst.remaining(), app_in.remaining());
                dst.put(app_in.slice(app_in.position(), len));
                app_in.position(app_in.position() + len);
                continue;
            }
            flush();
            if(!started || task_pending)
                break;
            if(engine.isInboundDone())
                return dst.position() == start? -1 : dst.position() - start;
            if(engine.getHandshakeStatus() == NEED_WRAP || !unwrap())
                break;
        }
        return dst.position() - start;
    }

    /** Best effort close_notify, without blocking on the socket or on delegated tasks. */
    public synchronized void close(boolean graceful) throws IOException {
        try {
            if(graceful && started && !task_pending && task_failure == null && isOpen()) {
                flush();
                if(!task_pending && !net_out.hasRemaining()) {
                    engine.closeOutbound();
                    if(!engine.isOutboundDone()) {
                        wrap(new ByteBuffer[]{EMPTY.duplicate()}, 0, 1);
                        flushOutput();
                    }
                }
            }
        }
        finally {
            channel.close();
        }
    }

    @Override public void close() throws IOException {close(true);}

    protected boolean flushOutput() throws IOException {
        if(net_out.hasRemaining())
            channel.write(net_out);
        return !net_out.hasRemaining();
    }

    protected SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length) throws IOException {
        while(true) {
            net_out.clear();
            SSLEngineResult result=engine.wrap(srcs, offset, length, net_out);
            net_out.flip();
            if(result.getStatus() != SSLEngineResult.Status.BUFFER_OVERFLOW) {
                checkFinished(result);
                return result;
            }
            // No pending output may be overwritten when resizing a buffer.
            if(result.bytesProduced() != 0 || result.bytesConsumed() != 0)
                throw new SSLException("unexpected progress on TLS wrap overflow");
            net_out=allocate(Math.max(net_out.capacity() * 2, engine.getSession().getPacketBufferSize())).flip();
        }
    }

    protected boolean unwrap() throws IOException {
        while(true) {
            SSLEngineResult.HandshakeStatus status=engine.getHandshakeStatus();
            if(status != NEED_UNWRAP_AGAIN && (underflow || net_in.position() == 0)) {
                int packet_size=engine.getSession().getPacketBufferSize();
                if(net_in.capacity() < packet_size) {
                    ByteBuffer larger=allocate(packet_size);
                    larger.put(net_in.flip());
                    net_in=larger;
                }
                if(!net_in.hasRemaining())
                    throw new SSLException("TLS input exceeds the maximum packet size");
                int read=channel.read(net_in);
                if(read == -1) {
                    engine.closeInbound(); // detects a truncated TLS stream
                    return true;
                }
                if(read == 0)
                    return false;
                underflow=false;
            }
            if(app_in.hasRemaining())
                throw new SSLException("TLS engine produced application data before the handshake completed");
            app_in.clear();
            net_in.flip();
            SSLEngineResult result=engine.unwrap(net_in, app_in);
            net_in.compact();
            app_in.flip();
            checkFinished(result);
            switch(result.getStatus()) {
                case BUFFER_OVERFLOW:
                    if(result.bytesProduced() != 0 || result.bytesConsumed() != 0)
                        return true;
                    app_in=allocate(Math.max(app_in.capacity() * 2, engine.getSession().getApplicationBufferSize())).flip();
                    break;
                case BUFFER_UNDERFLOW:
                    underflow=true;
                    if(progress(result, status))
                        return true;
                    if(status == NEED_UNWRAP_AGAIN)
                        throw new SSLException("TLS engine made no progress unwrapping buffered data");
                    break; // read more ciphertext, or return if the socket would block
                case CLOSED:
                    return true;
                default:
                    if(!progress(result, status))
                        throw new SSLException("TLS engine made no progress unwrapping data");
                    return true;
            }
        }
    }

    protected void checkFinished(SSLEngineResult result) {
        if(result.getHandshakeStatus() == FINISHED)
            handshake_complete=true;
    }

    protected void runTasks() throws IOException {
        List<Runnable> tasks=new ArrayList<>();
        for(Runnable task; (task=engine.getDelegatedTask()) != null;)
            tasks.add(task);
        if(tasks.isEmpty())
            throw new SSLException("TLS engine needs a delegated task but none is available");
        task_pending=true;
        try {
            executor.execute(() -> {
                try {
                    tasks.forEach(Runnable::run);
                }
                catch(Throwable t) {
                    task_failure=t;
                }
                finally {
                    task_pending=false;
                    resume.run();
                }
            });
        }
        catch(RuntimeException ex) {
            task_pending=false;
            throw new SSLException("failed submitting TLS delegated tasks", ex);
        }
    }

    protected void checkTask() throws SSLException {
        if(!task_pending && task_failure != null)
            throw new SSLException("TLS delegated task failed", task_failure);
    }

    protected ByteBuffer allocate(int size) {return direct? ByteBuffer.allocateDirect(size) : ByteBuffer.allocate(size);}

    protected static boolean hasRemaining(ByteBuffer[] srcs, int offset, int length) {
        for(int i=offset; i < offset+length; i++)
            if(srcs[i].hasRemaining())
                return true;
        return false;
    }

    protected static boolean progress(SSLEngineResult result, SSLEngineResult.HandshakeStatus previous) {
        return result.bytesConsumed() > 0 || result.bytesProduced() > 0 || result.getHandshakeStatus() != previous;
    }
}
