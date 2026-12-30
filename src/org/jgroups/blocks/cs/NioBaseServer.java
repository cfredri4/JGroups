package org.jgroups.blocks.cs;

import org.jgroups.Address;
import org.jgroups.annotations.ManagedAttribute;
import org.jgroups.annotations.ManagedOperation;
import org.jgroups.conf.AttributeType;
import org.jgroups.util.SocketFactory;
import org.jgroups.util.ThreadFactory;

import java.nio.channels.*;
import java.util.Iterator;
import java.util.Map;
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

    @ManagedAttribute(description="Deprecated; ignored, use send_buffer_bytes instead",writable=true)
    @Deprecated(since="5.5.9")
    protected int               max_send_buffers=12;

    @ManagedAttribute(description="Limit on queued outgoing bytes per connection, including length prefixes. " +
      "Changing this value affects new connections only",type=AttributeType.BYTES,writable=true)
    protected int               send_buffer_bytes=8 * 64 * 1024;

    @ManagedAttribute(description="Number of times select() was called",type=AttributeType.SCALAR)
    protected int               num_selects;

    @Deprecated(since="5.5.9")
    protected boolean           copy_on_partial_write=true; // ignored

    protected long              reader_idle_time=20000;

    protected boolean           use_direct_memory=true;



    protected NioBaseServer(ThreadFactory f, SocketFactory sf, int recv_buf_size) {
        super(f, sf, recv_buf_size);
    }

    /** @deprecated Ignored; use {@link #sendBufferBytes()} instead. */
    @Deprecated(since="5.5.9")
    public int            maxSendBuffers()              {return max_send_buffers;}
    /** @deprecated Ignored; use {@link #sendBufferBytes(int)} instead. */
    @Deprecated(since="5.5.9")
    public NioBaseServer  maxSendBuffers(int num)       {return this;}
    public int            sendBufferBytes()             {return send_buffer_bytes;}
    public NioBaseServer  sendBufferBytes(int num)      {send_buffer_bytes=num; return this;}
    public boolean        selectorOpen()                {return selector != null && selector.isOpen();}
    public boolean        acceptorRunning()             {return acceptor != null && acceptor.isAlive();}
    public int            numSelects()                  {return num_selects;}
    /** @deprecated Pending writes are always copied. */
    @Deprecated(since="5.5.9")
    public boolean        copyOnPartialWrite()          {return true;}
    public long           readerIdleTime()              {return reader_idle_time;}
    public NioBaseServer  readerIdleTime(long t)        {reader_idle_time=t; return this;}
    public boolean        useDirectMemory()             {return use_direct_memory;}
    public NioBaseServer  useDirectMemory(boolean b)    {this.use_direct_memory=b; return this;}

    /** @deprecated Pending writes are always copied. */
    @Deprecated(since="5.5.9")
    public NioBaseServer  copyOnPartialWrite(boolean b) {return this;}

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
                  .append("  message_writer: ").append(conn.message_writer).append("\n");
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
        return new NioConnection(dest, this);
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
                            SocketChannel ch=(SocketChannel)key.channel();
                            // https://issues.redhat.com/browse/JGRP-2727
                            if((ch.isConnectionPending() && ch.finishConnect()) || ch.isConnected()) {
                                conn.clearSelectionKey(SelectionKey.OP_CONNECT);
                            }
                        }
                        else if(key.isAcceptable())
                            handleAccept(key);
                        else {
                            if(key.isReadable())
                                conn.read();
                            if(key.isWritable())
                                conn.sendPending();
                        }
                    }
                    catch(Throwable ex) {
                        if(conn != null)
                            closeConnection(conn);
                    }
                    finally {
                        if(key.isValid())
                            it.remove();
                    }
                }
            }
            acceptorDone();
        }


        protected boolean doSelect() {
            try {
                int num=selector.select();
                num_selects++;
                checkforPendingRegistrations();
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
