import model.Message;
import model.MessageType;
import model.PeerInfo;

import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Comparator;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class Bootstrapper {
    private final int port;
    private final Set<PeerInfo> peers = ConcurrentHashMap.newKeySet();
    private final ExecutorService workers = Executors.newCachedThreadPool();

    public Bootstrapper(int port) {
        this.port = port;
    }

    public void run() {
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("[BOOTSTRAP] port:" + port);
            while (true) {
                Socket socket = serverSocket.accept();
                workers.submit(() -> handle(socket));
            }
        } catch (Exception e) {
            throw new IllegalStateException("Bootstrap failed", e);
        }
    }

    private void handle(Socket socket) {
        try (socket;
             ObjectInputStream in = new ObjectInputStream(socket.getInputStream());
             ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream())) {
            Object raw = in.readObject();
            Message request = (Message) raw;
            Message response = new Message(MessageType.BOOTSTRAP_REPLY);
            if (request.type == MessageType.BOOTSTRAP_REGISTER && request.sender != null) {
                synchronized (peers) {
                    response.peer = peers.stream()
                            .filter(peer -> !peer.equals(request.sender))
                            .min(Comparator.naturalOrder())
                            .orElse(null);
                    peers.add(request.sender);
                }
                response.ok = true;
            } else {
                response = Message.error("Unsupported bootstrap message");
            }
            out.writeObject(response);
            out.flush();
        } catch (Exception ignored) {
            // Bootstrap is intentionally best-effort. Nodes retry by restarting.
        }
    }

    public static void bootstrap(int port) {
        new Bootstrapper(port).run();
    }
}
