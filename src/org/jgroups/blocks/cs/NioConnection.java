package org.jgroups.blocks.cs;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.Version;
import org.jgroups.nio.MessageReader;
import org.jgroups.nio.MessageWriter;
import org.jgroups.stack.IpAddress;
import org.jgroups.util.ByteArrayDataOutputStream;
import org.jgroups.util.ByteBufferInputStream;
import org.jgroups.util.Util;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.Arrays;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import static java.nio.channels.SelectionKey.*;

/**
 * An NIO based impl of {@link Connection}
 * @author Bela Ban
 * @since  3.6.5
 */
public class NioConnection extends Connection {
    protected final SocketChannel     channel;        // the channel to the peer
    protected SelectionKey            key;
    protected final MessageWriter     message_writer;
    protected final MessageReader     message_reader;
    @Deprecated(since="5.5.9")
    protected boolean                 copy_on_partial_write=true; // ignored
    protected int                     partial_writes; // number of partial writes (write which did not write all bytes)
    protected int                     num_drops; // number of messages dropped due to insufficient capacity
    protected int                     peer_addr_size; // 0 until the peer address metadata has been read


     /** Creates a connection stub and binds it, use {@link #connect(Address)} to connect */
    public NioConnection(Address peer_addr, NioBaseServer server) throws Exception {
        this.server=server;
        if(peer_addr == null)
            throw new IllegalArgumentException("Invalid parameter peer_addr="+ peer_addr);
        this.peer_addr=peer_addr;
        channel=server.socketFactory().createSocketChannel("jgroups.nio.client");
        try {
            message_writer=new MessageWriter(channel, server.sendBufferBytes(), server.useDirectMemory());
            channel.configureBlocking(false);
            setSocketParameters(channel.socket());
            last_access=getTimestamp(); // last time a message was sent or received (ns)
            message_reader=new MessageReader(channel, 1024, server.useDirectMemory(), this::setClosedGracefully).maxLength(server.getMaxLength());
        }
        catch(Exception | Error ex) {
            Util.close(channel);
            throw ex;
        }
    }

    public NioConnection(SocketChannel channel, NioBaseServer server) throws Exception {
        this.channel=channel;
        this.server=server;
        setSocketParameters(this.channel.socket());
        channel.configureBlocking(false);
        message_writer=new MessageWriter(channel, server.sendBufferBytes(), server.useDirectMemory());
        if(!server.usePeerConnections())
            peer_addr=new IpAddress((InetSocketAddress)channel.getRemoteAddress());
        message_reader=new MessageReader(channel, 1024, server.useDirectMemory(), this::setClosedGracefully).maxLength(server.getMaxLength());
        last_access=getTimestamp(); // last time a message was sent or received (ns)
    }

    @Override
    public boolean isConnected() {return channel != null && channel.isConnected();}

    @Override
    public boolean isConnectionPending() {return channel != null && channel.isConnectionPending();}

    @Override
    public boolean isClosed() {return channel == null || !channel.isOpen();}

    @Override
    public Address localAddress() {
        InetSocketAddress local_addr=null;
        if(channel != null) {
            try {local_addr=(InetSocketAddress)channel.getLocalAddress();} catch(IOException e) {}
        }
        return local_addr != null? new IpAddress(local_addr) : null;
    }

    public SelectionKey  key()                         {return key;}
    public NioConnection key(SelectionKey k)           {this.key=k; return this;}
    /** @deprecated Pending writes are always copied. */
    @Deprecated(since="5.5.9")
    public NioConnection copyOnPartialWrite(boolean b) {return this;}
    /** @deprecated Pending writes are always copied. */
    @Deprecated(since="5.5.9")
    public boolean       copyOnPartialWrite()          {return true;}
    public int           numPartialWrites()            {return partial_writes;}
    public int           numDrops()                    {return num_drops;}
    public NioConnection reset()                       {num_drops=partial_writes=0; return this;}

    public synchronized void registerSelectionKey(int interest_ops) {
        if(key != null && key.isValid()) {
            int old_ops=key.interestOpsOr(interest_ops);
            if((old_ops & interest_ops) != interest_ops)
                key.selector().wakeup(); // apply newly enabled interests even if select() is already blocked
        }
    }

    public synchronized void clearSelectionKey(int interest_ops) {
        if(key != null && key.isValid())
            key.interestOps(key.interestOps() & ~interest_ops);
    }

    @Override
    public void connect(Address dest) throws Exception {
        connect(dest, server.usePeerConnections());
    }

    protected void connect(Address dest, boolean send_local_addr) throws Exception {
        SocketAddress destAddr=((IpAddress)dest).getSocketAddress();
        try {
            if(!server.deferClientBinding())
                this.channel.bind(new InetSocketAddress(server.clientBindAddress(), server.clientBindPort()));
            this.key=((NioBaseServer)server).register(channel, OP_CONNECT | OP_READ, this);
            boolean success=Util.connect(channel, destAddr);
            if(success || channel.finishConnect())
                clearSelectionKey(OP_CONNECT);
            if(this.channel.getLocalAddress() != null && this.channel.getLocalAddress().equals(destAddr))
                throw new IllegalStateException("socket's bind and connect address are the same: " + destAddr);
            if(send_local_addr)
                sendLocalAddress(server.localAddress());
        }
        catch(Exception t) {
            close();
            throw t;
        }
    }

    @Override
    public void start() throws Exception {
        ; // nothing to be done here
    }

    @Override
    public void send(byte[] buf, int offset, int length) throws Exception {
        send(ByteBuffer.wrap(buf, offset, length));
    }

    /**
     * Sends a message. If the new message does not fit in the send queue, tries to flush previously queued
     * bytes before dropping the message.
     */
    @Override
    public void send(ByteBuffer buf) throws Exception {
        send(() -> message_writer.writeMessage(buf), true);
    }

    @Override
    public void send(ByteBuffer[] bufs) throws Exception {
        send(() -> message_writer.writeMessage(bufs), true);
    }

    /** Read the length first, then the actual data. This method is not reentrant and access must be synchronized */
    public void read() throws Exception {
        for(;;) { // try to receive as many msgs as possible, until no more msgs are ready or the conn is closed
            try {
                if(!_read())
                    break;
                updateLastAccessed();
            }
            catch(Exception ex) {
                if(!(ex instanceof SocketException || ex instanceof EOFException || ex instanceof ClosedChannelException))
                    server.log.warn("%s: failed handling message from %s: %s", server.localAddress(), peerAddress(), ex);
                server.closeConnection(NioConnection.this);
                return;
            }
        }
    }

    @Override
    public void close() throws IOException {
        close(true);
    }

    @Override
    public void close(boolean graceful) throws IOException {
        if(isClosed())
            return;
        try {
            if(graceful && !closed_gracefully)
                send(message_writer::writeGracefulClose, false);
            else
                sendPending();
        }
        catch(Throwable ignored) {
        }
        finally {
            Util.close(channel);
        }
    }

    public void flush() {
        try {sendPending();} catch(Throwable ignored) {}
    }

    public String toString() {
        InetSocketAddress local=null, remote=null;
        try {local=channel != null? (InetSocketAddress)channel.getLocalAddress() : null;} catch(Throwable t) {}
        try {remote=channel != null? (InetSocketAddress)channel.getRemoteAddress() : null;} catch(Throwable t) {}
        String loc=local == null ? "n/a" : local.getHostString() + ":" + local.getPort(),
          rem=remote == null? "n/a" : remote.getHostString() + ":" + remote.getPort();
        return String.format("<%s --> %s> (%d secs old) [%s] message_writer: %s, message_reader: %s",
                             loc, rem, TimeUnit.SECONDS.convert(getTimestamp() - last_access, TimeUnit.NANOSECONDS),
                             status(), message_writer, message_reader);
    }

    @Override
    public String status() {
        if(channel == null)       return "n/a";
        if(isClosed())            return closed_gracefully? "closed gracefully" : "closed";
        if(isConnected())         return "connected";
        if(isConnectionPending()) return "connection pending";
        return                           "open";
    }

    protected boolean _read() throws Exception {
        ByteBuffer msg;
        Receiver   receiver=server.receiver();

        if(peer_addr == null) {
            if((peer_addr=readPeerAddress()) == null)
                return false;
            server.handleIncomingConnection(peer_addr, this);
            return !isClosed(); // a rejected connection may still have read-ahead data
        }
        if((msg=message_reader.readMessage()) == null)
            return false;
        if(receiver != null)
            receiver.receive(peer_addr, msg);
        return true;
    }

    /**
     * Writes new or previously queued data, updating the connection's write interest.
     * @throws Exception If the send failed, e.g. because the channel was closed
     */
    protected void send(Callable<Boolean> write, boolean count_drops) throws Exception {
        send_lock.lock();
        try {
            boolean accepted=write.call();
            if(count_drops && !accepted)
                num_drops++;
            if(message_writer.isEmpty())
                clearSelectionKey(OP_WRITE);
            else {
                registerSelectionKey(OP_WRITE);
                partial_writes++;
            }
        }
        catch(Exception ex) {
            if(!(ex instanceof SocketException || ex instanceof EOFException || ex instanceof ClosedChannelException))
                server.log.error("%s: failed sending message to %s: %s", server.localAddress(), peerAddress(), ex);
            throw ex;
        }
        finally {
            send_lock.unlock();
        }
    }

    protected void sendPending() throws Exception {
        send(message_writer::flush, false);
    }

    protected void setSocketParameters(Socket client_sock) throws SocketException {
        try {
            if(server.sendBufferSize() > 0)
                client_sock.setSendBufferSize(server.sendBufferSize());
        }
        catch(IllegalArgumentException ex) {
            server.log.error("%s: exception setting send buffer to %d bytes: %s", server.localAddress(), server.sendBufferSize(), ex);
        }
        try {
            if(server.receiveBufferSize() > 0)
                client_sock.setReceiveBufferSize(server.receiveBufferSize());
        }
        catch(IllegalArgumentException ex) {
            server.log.error("%s: exception setting receive buffer to %d bytes: %s", server.localAddress(), server.receiveBufferSize(), ex);
        }

        client_sock.setKeepAlive(true);
        client_sock.setTcpNoDelay(server.tcpNodelay());
        if(server.linger() >= 0)
            client_sock.setSoLinger(true, server.linger());
        else
            client_sock.setSoLinger(false, -1);
    }

    protected void sendLocalAddress(Address local_addr) throws Exception {
        try {
            int addr_size=local_addr.serializedSize();
            int expected_size=cookie.length + Global.SHORT_SIZE*2 + addr_size;
            ByteArrayDataOutputStream out=new ByteArrayDataOutputStream(expected_size +2);
            out.write(cookie, 0, cookie.length);
            out.writeShort(Version.version);
            out.writeShort(addr_size); // address size
            local_addr.writeTo(out);
            ByteBuffer buf=ByteBuffer.wrap(out.buffer(), 0, out.position());
            send(() -> message_writer.writeRaw(buf), false);
        }
        catch(Exception ex) {
            close();
            throw ex;
        }
    }

    /** Reads the peer address using the same receive buffer as subsequent messages. */
    protected Address readPeerAddress() throws IOException {
        if(!channel.isOpen())
            return null;
        if(peer_addr_size == 0) {
            ByteBuffer metadata=message_reader.readRaw(cookie.length + Global.SHORT_SIZE*2);
            if(metadata == null)
                return null;
            byte[] received_cookie=new byte[cookie.length];
            metadata.get(received_cookie);
            if(!Arrays.equals(cookie, received_cookie))
                throw new IOException(String.format("%s: readPeerAddress(): cookie %s sent by %s does not match own cookie",
                                                    channel.getLocalAddress(), Util.byteArrayToHexString(received_cookie),
                                                    channel.getRemoteAddress()));
            short version=metadata.getShort();
            if(!Version.isBinaryCompatible(version))
                throw new IOException(String.format("%s: readPeerAddress(): packet from %s has different version (%s) from ours (%s)",
                                                    channel.getLocalAddress(), channel.getRemoteAddress(), Version.print(version),
                                                    Version.printVersion()));
            int size=Short.toUnsignedInt(metadata.getShort());
            if(size != 7 && size != 23) // address length byte, IPv4/IPv6 (+ scope ID), port
                throw new IOException("invalid peer address size: " + size);
            peer_addr_size=size;
        }
        ByteBuffer buf=message_reader.readRaw(peer_addr_size);
        if(buf == null)
            return null;
        int len=buf.get(0);
        if((peer_addr_size == 7 && len != Global.IPV4_SIZE) || (peer_addr_size == 23 && len != Global.IPV6_SIZE))
            throw new IOException("peer address length does not match its size: " + len);
        IpAddress addr=new IpAddress();
        addr.readFrom(new ByteBufferInputStream(buf));
        peer_addr_size=0;
        return addr;
    }
}
