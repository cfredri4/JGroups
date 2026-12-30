package org.jgroups.tests;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.Version;
import org.jgroups.blocks.cs.NioConnection;
import org.jgroups.blocks.cs.NioBaseServer;
import org.jgroups.blocks.cs.Connection;
import org.jgroups.blocks.cs.Receiver;
import org.jgroups.stack.IpAddress;
import org.jgroups.util.ByteArrayDataOutputStream;
import org.jgroups.util.FastArray;
import org.jgroups.util.StackType;
import org.jgroups.util.Util;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.IOException;
import java.net.UnknownHostException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static org.jgroups.blocks.cs.Connection.cookie;

/**
 * Tests the peer-address handshake in {@link NioConnection}.
 * @author Bela Ban
 * @since  5.5.6
 */
@Test(groups=Global.FUNCTIONAL,singleThreaded=true,dataProvider="createAddress")
public class NioPeerAddressTest {
    protected TestConnection conn;
    protected NioBaseServer server;
    protected boolean reject;
    protected MockSocketChannel channel;
    protected Address ipv4, ipv6;

    @DataProvider
    protected Object[][] createAddress() {
        return new Object[][] {
          {ipv4},
          {ipv6}
        };
    }

    @BeforeClass
    protected void createAddresses() throws UnknownHostException {
        ipv4=new IpAddress(Util.getLoopback(StackType.IPv4), 8000);
        ipv6=new IpAddress(Util.getLoopback(StackType.IPv6), 8000);
    }

    @BeforeMethod
    protected void setup() throws Exception {
        reject=false;
        channel=new MockSocketChannel();
        server=new NioBaseServer(null, null, 0) {
            @Override
            public void handleIncomingConnection(Address peer, Connection connection) throws IOException {
                if(reject)
                    channel.close();
            }
        };
        server.usePeerConnections(true);
        server.useDirectMemory(false);
        conn=new TestConnection(channel, server);
    }

    public void testFullRead(Address addr) throws IOException {
        byte[] bytes_to_read=create(addr);
        channel.bytesToRead(bytes_to_read);
        Address tmp=conn.readPeerAddress();
        assert addr.equals(tmp);
    }

    public void testPartialRead(Address addr) throws IOException {
        byte[] bytes_to_read=create(addr);
        List<byte[]> fragments=new FastArray<>();
        fragments.add(Arrays.copyOfRange(bytes_to_read, 0, 8));
        fragments.add(Arrays.copyOfRange(bytes_to_read, 8, 9));
        fragments.add(Arrays.copyOfRange(bytes_to_read, 9, 10));
        fragments.add(Arrays.copyOfRange(bytes_to_read, 10, 14));
        fragments.add(Arrays.copyOfRange(bytes_to_read, 14, bytes_to_read.length));
        for(int i=0; i < fragments.size(); i++) {
            byte[] frag=fragments.get(i);
            channel.addBytesToRead(frag);
            Address tmp=conn.readPeerAddress();
            if(i == fragments.size()-1)
                assert Objects.equals(tmp, addr);
            else
                assert tmp == null;
        }
    }

    public void testReadFromClosedChannel(Address addr) throws IOException {
        byte[] bytes_to_read=create(addr);
        channel.close();
        channel.bytesToRead(bytes_to_read);
        Address tmp=conn.readPeerAddress();
        assert tmp ==null;
    }

    public void testReadAndClose(Address addr) throws IOException {
        byte[] bytes_to_read=create(addr);
        channel.addBytesToRead(Arrays.copyOfRange(bytes_to_read, 0, 8));
        Address tmp=conn.readPeerAddress();
        assert tmp ==null;
        channel.addBytesToRead(Arrays.copyOfRange(bytes_to_read, 8,14));
        channel.close();
        tmp=conn.readPeerAddress();
        assert tmp ==null;
    }

    public void testReadAhead(Address addr) throws Exception {
        byte[] peer=create(addr), payload={1, 2, 3};
        channel.bytesToRead(ByteBuffer.allocate(peer.length + Integer.BYTES + payload.length)
                              .put(peer).putInt(payload.length).put(payload).flip());
        server.receiver(new Receiver() {
            @Override
            public void receive(Address sender, byte[] buf, int offset, int length) {
                throw new AssertionError("expected a ByteBuffer");
            }
            @Override
            public void receive(Address sender, ByteBuffer buf) {
                assert addr.equals(sender);
                assert buf.equals(ByteBuffer.wrap(payload));
                assert !channel.bytesToRead().hasRemaining();
                conn.received++;
            }
        });
        conn.read();
        assert addr.equals(conn.peerAddress());
        assert conn.received == 1;
    }

    public void testRejectedConnectionWithReadAhead(Address addr) throws Exception {
        byte[] peer=create(addr);
        channel.bytesToRead(ByteBuffer.allocate(peer.length + Integer.BYTES + 1)
                              .put(peer).putInt(1).put((byte)1).flip());
        server.receiver(new Receiver() {
            @Override
            public void receive(Address sender, byte[] buf, int offset, int length) {
                throw new AssertionError("message from rejected connection");
            }
            @Override
            public void receive(Address sender, ByteBuffer buf) {
                throw new AssertionError("message from rejected connection");
            }
        });
        reject=true;
        conn.read();
        assert conn.isClosed();
    }

    protected static class TestConnection extends NioConnection {
        int received;

        TestConnection(MockSocketChannel channel, NioBaseServer server) throws Exception {
            super(channel, server);
        }

        @Override
        public Address readPeerAddress() throws IOException {
            return super.readPeerAddress();
        }

        @Override
        protected void setSocketParameters(Socket sock) {
            // MockSocketChannel has no associated socket.
        }
    }

    protected static byte[] create(Address addr) throws IOException {
        int addr_size=addr.serializedSize();
        int expected_size=cookie.length + Global.SHORT_SIZE*2 + addr_size;
        ByteArrayDataOutputStream out=new ByteArrayDataOutputStream(expected_size);
        out.write(cookie, 0, cookie.length);
        out.writeShort(Version.version);
        out.writeShort(addr_size); // address size
        addr.writeTo(out);
        return out.buffer();
    }

}
