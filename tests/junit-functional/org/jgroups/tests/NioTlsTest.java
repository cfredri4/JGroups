package org.jgroups.tests;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.BytesMessage;
import org.jgroups.Event;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.PhysicalAddress;
import org.jgroups.blocks.cs.BaseServer;
import org.jgroups.blocks.cs.NioServer;
import org.jgroups.blocks.cs.NioClient;
import org.jgroups.blocks.cs.ReceiverAdapter;
import org.jgroups.blocks.cs.TcpServer;
import org.jgroups.nio.TlsChannel;
import org.jgroups.protocols.TCP_NIO2;
import org.jgroups.protocols.TCPPING;
import org.jgroups.protocols.UNICAST3;
import org.jgroups.protocols.pbcast.GMS;
import org.jgroups.protocols.pbcast.NAKACK2;
import org.jgroups.protocols.pbcast.STABLE;
import org.jgroups.stack.IpAddress;
import org.jgroups.util.DefaultThreadFactory;
import org.jgroups.util.SslContextFactory;
import org.jgroups.util.TLS;
import org.jgroups.util.TLSClientAuth;
import org.jgroups.util.Util;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import javax.net.ssl.SSLEngine;
import java.io.DataInput;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** TLS transport tests using a self-signed certificate generated for each test run. */
@Test(groups=Global.FUNCTIONAL,singleThreaded=true)
public class NioTlsTest {
    protected static final String PASSWORD="password";
    protected static Path directory, keystore;

    @BeforeClass protected void createKeystore() throws Exception {
        directory=Files.createTempDirectory("jgroups-nio-tls");
        keystore=directory.resolve("keystore.p12");
        String keytool=Path.of(System.getProperty("java.home"), "bin", System.getProperty("os.name").startsWith("Windows")? "keytool.exe" : "keytool").toString();
        Process process=new ProcessBuilder(keytool, "-genkeypair", "-alias", "nio-tls", "-keyalg", "RSA", "-keysize", "2048",
          "-dname", "CN=JGroups NIO TLS test", "-validity", "365", "-storetype", "PKCS12", "-keystore", keystore.toString(),
          "-storepass", PASSWORD, "-keypass", PASSWORD, "-noprompt").redirectErrorStream(true).start();
        if(!process.waitFor(30, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IllegalStateException("keytool timed out");
        }
        if(process.exitValue() != 0)
            throw new IllegalStateException("keytool failed: " + new String(process.getInputStream().readAllBytes()));
    }

    @AfterClass(alwaysRun=true) protected void deleteKeystore() throws IOException {
        if(keystore != null)
            Files.deleteIfExists(keystore);
        if(directory != null)
            Files.deleteIfExists(directory);
    }

    @DataProvider protected Object[][] transports() {
        return new Object[][]{{null, true, true}, {"TLSv1.3", true, true}, {"TLSv1.3", true, false}, {"TLSv1.3", false, true},
          {"TLSv1.2", true, true}, {"TLSv1.2", true, false}, {"TLSv1.2", false, true}};
    }

    @Test(dataProvider="transports")
    public void testTransfer(String protocol, boolean nio_a, boolean nio_b) throws Exception {
        BlockingQueue<byte[]> received_a=new LinkedBlockingQueue<>(), received_b=new LinkedBlockingQueue<>();
        try(BaseServer a=createServer(nio_a, tls(protocol)); BaseServer b=createServer(nio_b, tls(protocol))) {
            a.receiver(receiver(received_a));
            b.receiver(receiver(received_b));
            a.start();
            b.start();

            // Send immediately: with NIO the first message can be queued before the handshake completes.
            byte[] hello={1,2,3};
            a.send(b.localAddress(), hello, 0, hello.length);
            assert Arrays.equals(hello, received_b.poll(10, TimeUnit.SECONDS));
            b.send(a.localAddress(), hello, 0, hello.length);
            assert Arrays.equals(hello, received_a.poll(10, TimeUnit.SECONDS));

            if(protocol == null)
                return; // the plaintext path is unchanged; partial-write tests below exercise TLS

            // Large messages with small socket send buffers exercise multiple records and partial writes.
            byte[] bytes=new byte[512 * 1024];
            new Random(1).nextBytes(bytes);
            byte[] expected=bytes.clone();
            a.send(b.localAddress(), ByteBuffer.wrap(bytes));
            Arrays.fill(bytes, (byte)0); // copy_on_partial_write allows immediate reuse of the source buffer
            assert Arrays.equals(expected, received_b.poll(10, TimeUnit.SECONDS));
            b.send(a.localAddress(), ByteBuffer.wrap(expected));
            assert Arrays.equals(expected, received_a.poll(10, TimeUnit.SECONDS));
        }
    }

    public void testCluster() throws Exception {
        BlockingQueue<Message> messages=new LinkedBlockingQueue<>();
        int port;
        try(ServerSocket sock=new ServerSocket(0, 1, Util.getLoopback())) {
            port=sock.getLocalPort();
        }
        try(JChannel a=createChannel(port); JChannel b=createChannel(port)) {
            a.connect("NioTlsTest");
            PhysicalAddress addr=(PhysicalAddress)a.down(new Event(Event.GET_PHYSICAL_ADDRESS, a.address()));
            TCPPING ping=b.getProtocolStack().findProtocol(TCPPING.class);
            ping.setInitialHosts2(List.of(addr));
            b.setReceiver(new org.jgroups.Receiver() {
                @Override public void receive(Message msg) {messages.add(msg);}
            });
            b.connect("NioTlsTest");
            Util.waitUntilAllChannelsHaveSameView(10000, 100, a, b);
            assert a.getView().size() == 2;
            a.send(new BytesMessage(b.address(), new byte[]{1,2,3}));
            Message msg=messages.poll(10, TimeUnit.SECONDS);
            assert msg != null && msg.getLength() == 3;
        }
    }

    public void testStandaloneClient() throws Exception {
        BlockingQueue<byte[]> received=new LinkedBlockingQueue<>();
        try(NioServer server=(NioServer)createServer(true, tls("TLSv1.3")).usePeerConnections(false)) {
            server.receiver(receiver(received));
            server.start();
            try(NioClient client=new NioClient(null, 0, Util.getLoopback(), ((IpAddress)server.localAddress()).getPort())) {
                client.tls(tls("TLSv1.3")).socketConnectionTimeout(5000);
                client.start();
                client.send(ByteBuffer.wrap(new byte[]{1,2,3}));
                assert Arrays.equals(new byte[]{1,2,3}, received.poll(10, TimeUnit.SECONDS));
                assert client.isConnected();
                client.stop();
                Util.waitUntilTrue(5000, 20, () -> !client.acceptorRunning());
                client.start();
                client.send(ByteBuffer.wrap(new byte[]{4,5,6}));
                assert Arrays.equals(new byte[]{4,5,6}, received.poll(10, TimeUnit.SECONDS));
                assert client.isConnected();
            }
        }
    }

    public void testKeyUpdateAndPartialWrite() throws Exception {
        TLS config=tls("TLSv1.3");
        try(ServerSocketChannel listener=ServerSocketChannel.open().bind(new InetSocketAddress(Util.getLoopback(), 0));
            SocketChannel client=SocketChannel.open(listener.getLocalAddress()); SocketChannel server=listener.accept()) {
            client.configureBlocking(false);
            server.configureBlocking(false);
            SSLEngine client_engine=config.createEngine(config.createContext(), (InetSocketAddress)listener.getLocalAddress(), true);
            SSLEngine server_engine=config.createEngine(config.createContext(), null, false);
            LimitedSocketChannel limited=new LimitedSocketChannel(client);
            try(TlsChannel a=new TlsChannel(limited, client_engine, false, Runnable::run, () -> {}, 5000);
                TlsChannel b=new TlsChannel(server, server_engine, false, Runnable::run, () -> {}, 5000)) {
                a.beginHandshake();
                b.beginHandshake();
                ByteBuffer input=ByteBuffer.allocate(16);
                long deadline=System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while(!a.handshakeComplete() || !b.handshakeComplete()) {
                    assert System.nanoTime() < deadline : "handshake didn't complete";
                    a.read(input);
                    b.read(input);
                    Util.sleep(1);
                }
                client_engine.beginHandshake(); // TLS 1.3 post-handshake key update
                ByteBuffer outgoing=ByteBuffer.wrap(new byte[]{1,2,3});
                deadline=System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while(input.position() < 3) {
                    assert System.nanoTime() < deadline : "key update stalled application data";
                    a.write(outgoing);
                    b.read(input);
                    a.read(ByteBuffer.allocate(1)); // process the reciprocal update
                    Util.sleep(1);
                }
                assert input.get(0) == 1 && input.get(1) == 2 && input.get(2) == 3;
                input.clear();
                outgoing.rewind();
                while(input.position() < 3) {
                    assert System.nanoTime() < deadline : "reciprocal key update stalled application data";
                    b.write(outgoing);
                    a.read(input);
                    b.read(ByteBuffer.allocate(1));
                    Util.sleep(1);
                }
                assert input.get(0) == 1 && input.get(1) == 2 && input.get(2) == 3;

                // A TLS record is accepted from a gathering write even if the socket cannot write a single byte.
                // OP_WRITE must remain enabled when the application buffers are empty.
                limited.max_write=0;
                input.clear();
                ByteBuffer first=ByteBuffer.wrap(new byte[]{4,5}), second=ByteBuffer.wrap(new byte[]{6});
                assert a.write(new ByteBuffer[]{first, second}) == 3;
                assert !first.hasRemaining() && !second.hasRemaining();
                assert a.hasPendingOutput() && a.needsWrite(false);
                limited.max_write=13; // force an encrypted record to span several writes
                deadline=System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while(a.hasPendingOutput() || input.position() < 3) {
                    assert System.nanoTime() < deadline : "pending ciphertext wasn't flushed";
                    a.flush();
                    b.read(input);
                    Util.sleep(1);
                }
                assert input.get(0) == 4 && input.get(1) == 5 && input.get(2) == 6;
                assert !a.needsWrite(false);
            }
        }
    }

    protected static JChannel createChannel(int port) throws Exception {
        TCP_NIO2 transport=new TCP_NIO2().setBindAddress(Util.getLoopback()).setBindPort(port).setPortRange(10);
        transport.tls(tls("TLSv1.3"));
        return new JChannel(transport, new TCPPING(), new NAKACK2(), new UNICAST3(), new STABLE(), new GMS());
    }

    public void testIncomingHandshakeTimeout() throws Exception {
        try(NioServer server=(NioServer)createServer(true, tls("TLSv1.3"))) {
            server.socketConnectionTimeout(500);
            server.start();
            IpAddress addr=(IpAddress)server.localAddress();
            try(Socket stalled=new Socket(addr.getIpAddress(), addr.getPort())) {
                stalled.setSoTimeout(5000);
                assert stalled.getInputStream().read() == -1 : "silent TLS client was not closed";
            }
        }
    }

    public void testOutgoingHandshakeTimeout() throws Exception {
        try(ServerSocket silent=new ServerSocket(0, 1, Util.getLoopback());
            NioServer server=(NioServer)createServer(true, tls("TLSv1.3"))) {
            server.socketConnectionTimeout(500);
            server.start();
            Address dest=new IpAddress(Util.getLoopback(), silent.getLocalPort());
            server.send(dest, new byte[]{1}, 0, 1);
            try(Socket stalled=silent.accept()) {
                stalled.setSoTimeout(5000);
                while(stalled.getInputStream().read() != -1) {} // discard ClientHello
                Util.waitUntilTrue(5000, 20, () -> !server.hasConnection(dest));
                assert !server.hasConnection(dest);
            }
        }
    }

    public void testClientCertificateRequired() throws Exception {
        TLS without_key=tls("TLSv1.3").setSSLContext(new SslContextFactory().sslProtocol("TLS")
          .trustStoreFileName(keystore.toString()).trustStorePassword(PASSWORD).trustStoreType("pkcs12").build().sslContext());
        BlockingQueue<byte[]> received=new LinkedBlockingQueue<>();
        try(BaseServer a=createServer(true, without_key); BaseServer b=createServer(true, tls("TLSv1.3"))) {
            b.receiver(receiver(received));
            a.start();
            b.start();
            a.send(b.localAddress(), new byte[]{1}, 0, 1);
            Util.waitUntilTrue(5000, 20, () -> !a.hasConnection(b.localAddress()));
            assert !a.hasConnection(b.localAddress());
            assert b.getNumConnections() == 0;
            assert received.isEmpty();
        }
    }

    protected static TLS tls(String protocol) {
        return new TLS().enabled(protocol != null).setProtocols(protocol != null? new String[]{protocol} : null)
          .setClientAuth(TLSClientAuth.NEED)
          .setKeystorePath(keystore.toString()).setKeystorePassword(PASSWORD).setTruststorePath(keystore.toString()).setTruststorePassword(PASSWORD);
    }

    protected static BaseServer createServer(boolean nio, TLS tls) throws Exception {
        InetAddress loopback=Util.getLoopback();
        BaseServer server=nio? new NioServer(loopback, 0).tls(tls)
          : new TcpServer(new DefaultThreadFactory("tcp", false), tls.createSocketFactory(), loopback, 0, 0,
                          null, 0, 0);
        return server.usePeerConnections(true).socketConnectionTimeout(5000).sendBufferSize(4096);
    }

    protected static ReceiverAdapter receiver(BlockingQueue<byte[]> queue) {
        return new ReceiverAdapter() {
            @Override public void receive(Address sender, byte[] buf, int offset, int length) {
                queue.add(Arrays.copyOfRange(buf, offset, offset + length));
            }
            @Override public void receive(Address sender, DataInput in, int length) throws Exception {
                byte[] bytes=new byte[length];
                in.readFully(bytes);
                queue.add(bytes);
            }
            @Override public void receive(Address sender, ByteBuffer buf) {
                byte[] bytes=new byte[buf.remaining()];
                buf.get(bytes);
                queue.add(bytes);
            }
        };
    }
    protected static class LimitedSocketChannel extends MockSocketChannel {
        protected final SocketChannel delegate;
        protected int max_write=Integer.MAX_VALUE;

        protected LimitedSocketChannel(SocketChannel delegate) {this.delegate=delegate;}

        @Override public int read(ByteBuffer buf) throws IOException {return delegate.read(buf);}

        @Override public int write(ByteBuffer buf) throws IOException {
            int limit=buf.limit();
            buf.limit(buf.position() + Math.min(buf.remaining(), max_write));
            try {return delegate.write(buf);}
            finally {buf.limit(limit);}
        }
    }

}
