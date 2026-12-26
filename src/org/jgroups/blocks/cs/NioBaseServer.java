package org.jgroups.blocks.cs;

import org.jgroups.Address;
import org.jgroups.annotations.ManagedAttribute;
import org.jgroups.annotations.ManagedOperation;
import org.jgroups.conf.AttributeType;
import org.jgroups.nio.TlsChannel;
import org.jgroups.stack.IpAddress;
import org.jgroups.util.SocketFactory;
import org.jgroups.util.TLS;
import org.jgroups.util.ThreadFactory;

import javax.net.ssl.SSLContext;
import java.net.InetSocketAddress;
import java.nio.channels.*;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Base class for NIO clients / servers
 * @author Bela Ban
 * @since  3.6.5
 */
public abstract class NioBaseServer extends BaseServer {
    protected Selector          selector; // get notified about accepts, data ready to read/write etc
    protected Thread            acceptor; // the thread which calls select() in a loop
    protected final Lock        reg_lock=new ReentrantLock(); // for OP_CONNECT registrations
    protected volatile boolean  registration; // set to true after a registration; the acceptor sets it back to false

    @ManagedAttribute(description="Max number of send buffers. Changing this value affects new buffers only",writable=true)
    protected int               max_send_buffers=12; // size of send buffer array, will be doubled

    @ManagedAttribute(description="Number of times select() was called",type=AttributeType.SCALAR)
    protected int               num_selects;

    protected boolean           copy_on_partial_write=true;

    protected long              reader_idle_time=20000;

    protected boolean           use_direct_memory=true;
    protected TLS               tls;
    protected SSLContext        ssl_context;
    protected Executor          tls_tasks=ForkJoinPool.commonPool();
    protected final Set<NioConnection> pending_tls=ConcurrentHashMap.newKeySet();
    protected final Set<NioConnection> tls_resumes=ConcurrentHashMap.newKeySet();



    protected NioBaseServer(ThreadFactory f, SocketFactory sf, int recv_buf_size) {
        super(f, sf, recv_buf_size);
    }

    public int            maxSendBuffers()              {return max_send_buffers;}
    public NioBaseServer  maxSendBuffers(int num)       {this.max_send_buffers=num; return this;}
    public boolean        selectorOpen()                {return selector != null && selector.isOpen();}
    public boolean        acceptorRunning()             {return acceptor != null && acceptor.isAlive();}
    public int            numSelects()                  {return num_selects;}
    public boolean        copyOnPartialWrite()          {return copy_on_partial_write;}
    public long           readerIdleTime()              {return reader_idle_time;}
    public NioBaseServer  readerIdleTime(long t)        {reader_idle_time=t; return this;}
    public boolean        useDirectMemory()             {return use_direct_memory;}
    public NioBaseServer  useDirectMemory(boolean b)    {this.use_direct_memory=b; return this;}

    /** Sets TLS before starting the server; the socket factory continues to create ordinary NIO channels. */
    public NioBaseServer tls(TLS config) {
        return tls(config, config != null && config.enabled()? config.getOrCreateContext() : null);
    }

    public NioBaseServer tls(TLS config, SSLContext context) {
        if(running())
            throw new IllegalStateException("cannot change TLS while running");
        if(config != null && config.enabled() && context == null)
            throw new IllegalArgumentException("TLS requires an SSLContext");
        tls=config;
        ssl_context=config != null && config.enabled()? context : null;
        return this;
    }

    /** The executor's lifecycle is managed by the caller. Rejections should throw; inline execution blocks the I/O thread. */
    public NioBaseServer tlsTaskExecutor(Executor executor) {
        if(running())
            throw new IllegalStateException("cannot change the TLS executor while running");
        tls_tasks=Objects.requireNonNull(executor);
        return this;
    }

    protected TlsChannel createTlsChannel(SocketChannel ch, Address peer, boolean client, NioConnection conn) {
        if(ssl_context == null)
            return null;
        InetSocketAddress addr=client? (InetSocketAddress)((IpAddress)peer).getSocketAddress() : null;
        return new TlsChannel(ch, tls.createEngine(ssl_context, addr, client), useDirectMemory(), tls_tasks,
                              () -> resumeTls(conn), sock_conn_timeout);
    }

    protected void trackTls(NioConnection conn) {
        pending_tls.add(conn);
        selector.wakeup();
    }

    protected void untrackTls(NioConnection conn) {pending_tls.remove(conn); tls_resumes.remove(conn);}

    protected void tlsProgress(NioConnection conn) {
        if(conn.tlsSetupComplete() || conn.isClosed())
            pending_tls.remove(conn);
    }

    protected void resumeTls(NioConnection conn) {
        if(!conn.isClosed() && tls_resumes.add(conn))
            selector.wakeup();
    }

    protected void closePendingTls() {
        for(NioConnection conn: pending_tls) {
            try {conn.close(false);} catch(Exception ignored) {}
        }
        pending_tls.clear();
        tls_resumes.clear();
    }

    @Override public void stop() {
        super.stop();
        closePendingTls();
    }

    /** The selector sleeps until network activity, task completion, or the next TLS setup deadline. */
    protected long tlsSelectTimeout() {
        long now=System.nanoTime(), timeout=Long.MAX_VALUE;
        for(NioConnection conn: pending_tls) {
            long deadline=conn.tls_channel.deadline();
            if(deadline != 0)
                timeout=Math.min(timeout, deadline-now);
        }
        return timeout == Long.MAX_VALUE? 0 : Math.max(1, TimeUnit.NANOSECONDS.toMillis(timeout));
    }

    protected void processTlsEvents() {
        long now=System.nanoTime();
        for(NioConnection conn: pending_tls) {
            if(conn.tlsSetupComplete() || conn.isClosed())
                pending_tls.remove(conn);
            else if(conn.tls_channel.deadline() != 0 && now-conn.tls_channel.deadline() >= 0) {
                log.debug("%s: TLS connection setup with %s timed out", local_addr, conn.peerAddress());
                closeConnection(conn);
            }
        }
        for(NioConnection conn: tls_resumes) {
            if(!tls_resumes.remove(conn) || conn.isClosed())
                continue;
            try {conn.read();}
            catch(Exception ex) {closeConnection(conn);}
        }
    }

    public NioBaseServer  copyOnPartialWrite(boolean b) {
        this.copy_on_partial_write=b;
        synchronized(this) {
            for(Connection c: conns.values()) {
                NioConnection conn=(NioConnection)c;
                conn.copyOnPartialWrite(b);
            }
        }
        return this;
    }

    public synchronized int numPartialWrites() {
        int retval=0;
        for(Connection c: conns.values()) {
            NioConnection conn=(NioConnection)c;
            retval+=conn.numPartialWrites();
        }
        return retval;
    }

    public synchronized int numDrops() {
        int retval=0;
        for(Connection c: conns.values()) {
            NioConnection conn=(NioConnection)c;
            retval+=conn.numDrops();
        }
        return retval;
    }

    /** Prints send and receive buffers for all connections */
    @ManagedOperation(description="Prints the send and receive buffers")
    public String printBuffers() {
        StringBuilder sb=new StringBuilder("\n");
        synchronized(this) {
            for(Map.Entry<Address,Connection> entry: conns.entrySet()) {
                NioConnection conn=(NioConnection)entry.getValue();
                sb.append(entry.getKey()).append(":\n")
                  .append("  message_reader: ").append(conn.message_reader).append("\n")
                  .append("  send_buf: ").append(conn.send_buf).append("\n");
            }
        }
        return sb.toString();
    }

    protected SelectionKey register(SelectableChannel ch, int interest_ops, NioConnection conn) throws Exception {
        reg_lock.lock();
        try {
            registration=true;
            selector.wakeup(); // needed because registration will block until selector.select() returns
            return ch.register(selector, interest_ops, conn);
        }
        finally {
            reg_lock.unlock();
        }
    }

    @Override
    protected NioConnection createConnection(Address dest) throws Exception {
        return new NioConnection(dest, this).copyOnPartialWrite(copy_on_partial_write);
    }

    protected void handleAccept(SelectionKey key) throws Exception {
        ;
    }

    protected void acceptorDone() {

    }

    protected class Acceptor implements Runnable {

        public void run() {
            Iterator<SelectionKey> it=null;
            while(running.get() && doSelect()) {
                try {
                    it=selector.selectedKeys().iterator();
                }
                catch(Throwable ex) {
                    continue;
                }

                while(it.hasNext()) {
                    SelectionKey key=it.next();
                    NioConnection conn=(NioConnection)key.attachment();
                    try {
                        if(!key.isValid())
                            continue;
                        // a key can be connectable *and* readable (https://issues.redhat.com/browse/JGRP-2531)
                        if(key.isConnectable()) {
                            conn.finishConnect();
                        }
                        else if(key.isAcceptable())
                            handleAccept(key);
                        else {
                            if(key.isReadable())
                                conn.read();
                            if(key.isValid() && key.isWritable()) {
                                conn.send((Runnable)null);
                                if(conn.tls_channel != null && !conn.isClosed() && conn.tls_channel.hasBufferedInput())
                                    conn.read(); // a wrap may have unblocked buffered TLS input
                            }
                        }
                    }
                    catch(Throwable ex) {
                        if(conn != null)
                            closeConnection(conn);
                    }
                    finally {
                        it.remove();
                    }
                }
            }
            closePendingTls();
            acceptorDone();
        }


        protected boolean doSelect() {
            try {
                int num=ssl_context == null? selector.select() : selector.select(tlsSelectTimeout());
                num_selects++;
                checkforPendingRegistrations();
                if(ssl_context != null)
                    processTlsEvents();
                return num >= 0;
            }
            catch(ClosedSelectorException closed_ex) {
                log.trace("selector was closed; acceptor terminating");
                return false;
            }
            catch(Throwable t) {
                log.warn("acceptor failure", t);
            }
            return true;
        }



        protected void checkforPendingRegistrations() {
            if(registration) {
                reg_lock.lock(); // mostly uncontended -> fast
                try {
                    registration=false;
                }
                finally {
                    reg_lock.unlock();
                }
            }
        }
    }

}
