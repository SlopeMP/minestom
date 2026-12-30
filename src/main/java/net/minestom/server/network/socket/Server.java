package net.minestom.server.network.socket;

import net.minestom.server.MinecraftServer;
import net.minestom.server.network.packet.PacketParser;
import net.minestom.server.network.packet.PacketVanilla;
import net.minestom.server.network.player.PlayerSocketConnection;
import net.minestom.server.property.ServerProperties;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.UnknownNullability;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SocketChannel;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class Server {
    private volatile ConnectionFactory connectionFactory = PlayerSocketConnection::new;
    private volatile boolean stop;
    private final Set<PlayerSocketConnection> connections = ConcurrentHashMap.newKeySet();
    private final Set<Thread> ioThreads = ConcurrentHashMap.newKeySet();

    private final PacketParser.Client packetParser;

    private @UnknownNullability SocketAddress socketAddress;
    private @UnknownNullability String address;
    private int port;

    public Server(PacketParser.Client packetParser) {
        this.packetParser = packetParser;
    }

    public Server() {
        this(PacketVanilla.CLIENT_PACKET_PARSER);
    }

    /** The proxy owns the listener. Minestom consumes only local byte streams. */
    public static final class LocalAddress extends SocketAddress {
        private final InetSocketAddress frontend;

        public LocalAddress(InetSocketAddress frontend) {
            this.frontend = frontend;
        }
    }

    @ApiStatus.Internal
    public void init(SocketAddress address) throws IOException {
        if (!(address instanceof LocalAddress local)) throw new IOException("Expected embedded transport");
        this.socketAddress = address;
        this.address = local.frontend.getHostString();
        this.port = local.frontend.getPort();
    }

    @ApiStatus.Internal
    public void start() {
        Objects.requireNonNull(socketAddress);
    }

    public void accept(SocketChannel client, ClientInfo info) throws IOException {
        if (!isOpen() || !client.isOpen()) {
            client.close();
            return;
        }
        var reference = new AtomicReference<PlayerSocketConnection>();
        var reader = Thread.ofVirtual().name("Ms-Socket-Reader").unstarted(() -> playerReadLoop(reference.get()));
        var writer = Thread.ofVirtual().name("Ms-Socket-Writer").unstarted(() -> playerWriteLoop(reference.get()));
        var connection = connectionFactory.create(client, client.getRemoteAddress(), reader, writer);
        if (connection == null) {
            client.close();
            return;
        }
        connection.setClientInfo(info);
        reference.set(connection);
        connections.add(connection);
        ioThreads.add(reader);
        ioThreads.add(writer);
        if (!isOpen()) {
            connections.remove(connection);
            ioThreads.remove(reader);
            ioThreads.remove(writer);
            connection.disconnect();
            client.close();
            return;
        }
        reader.start();
        writer.start();
    }

    private void playerReadLoop(PlayerSocketConnection connection) {
        Objects.requireNonNull(connection, "connection cannot be null");
        try {
            while (!stop) {
                try {
                    // Read & process packets
                    connection.read(packetParser);
                } catch (ClosedChannelException | EOFException _) {
                    connection.disconnect(); // We closed the socket during read, just exit.
                    break;
                } catch (IOException e) {
                    if (!ServerProperties.SUPPRESS_CONNECTION_IO_ERRORS.get())
                        MinecraftServer.getExceptionManager().handleException(e);
                    connection.disconnect();
                    break;
                } catch (Throwable e) {
                    MinecraftServer.getExceptionManager().handleException(e);
                    connection.disconnect();
                    break;
                }
            }
        } finally {
            ioThreads.remove(Thread.currentThread());
        }
    }

    private void playerWriteLoop(PlayerSocketConnection connection) {
        Objects.requireNonNull(connection, "connection cannot be null");
        try {
            while (!stop) {
                try {
                    connection.flushSync();
                } catch (ClosedChannelException | EOFException _) {
                    connection.disconnect();
                } catch (IOException e) {
                    if (!ServerProperties.SUPPRESS_CONNECTION_IO_ERRORS.get())
                        MinecraftServer.getExceptionManager().handleException(e);
                    connection.disconnect();
                } catch (Throwable e) {
                    MinecraftServer.getExceptionManager().handleException(e);
                    connection.disconnect();
                }
                if (!connection.isOnline()) {
                    try {
                        connection.flushSync();
                    } catch (IOException _) {
                        // Ignore IO errors
                    } finally {
                        try {
                            connection.getChannel().close();
                        } catch (IOException _) {
                            // May error if it was disconnect client side
                        }
                    }
                    break; // Disconnect
                }
            }
        } finally {
            connection.cleanup(); // Cleanup pooling
            connections.remove(connection);
            ioThreads.remove(Thread.currentThread());
        }
    }

    public boolean isOpen() {
        return !stop;
    }

    public void stop() {
        this.stop = true;
        for (PlayerSocketConnection connection : connections) {
            connection.disconnect();
            try {
                connection.getChannel().close();
            } catch (IOException _) {
                // Ignore close errors during shutdown
            }
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        for (Thread thread : ioThreads) {
            if (thread == Thread.currentThread() || !thread.isAlive()) continue;
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) break;
            try {
                thread.join(remainingMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    public void setConnectionFactory(ConnectionFactory connectionFactory) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory);
    }

    public ConnectionFactory connectionFactory() {
        return connectionFactory;
    }

    @ApiStatus.Internal
    public PacketParser.Client packetParser() {
        return packetParser;
    }

    public SocketAddress socketAddress() {
        return socketAddress;
    }

    public String getAddress() {
        return address;
    }

    public int getPort() {
        return port;
    }
}
