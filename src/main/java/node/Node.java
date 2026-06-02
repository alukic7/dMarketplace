package node;

import commands.ConsoleCommand;
import ft.BackupService;
import ft.FailureDetector;
import ft.HeartbeatService;
import market.MarketService;
import market.SearchService;
import market.SubService;
import model.Item;
import model.Message;
import model.MessageType;
import model.PeerInfo;
import mutex.MutexService;
import node.config.ConfigLoader;

import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Scanner;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class Node {
    public static final int ID_SPACE = 65_536;

    private final ConfigLoader.Config config;
    private final PeerInfo self;
    private final ConcurrentMap<Integer, PeerInfo> peers = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, Long> lastSeen = new ConcurrentHashMap<>();
    private final Set<Integer> suspects = ConcurrentHashMap.newKeySet();
    private final Set<Integer> strongFailed = ConcurrentHashMap.newKeySet();
    private final Set<String> seenMembership = ConcurrentHashMap.newKeySet();
    private final ExecutorService workers = Executors.newCachedThreadPool();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    private final SearchService search;
    private final SubService subscriptions;
    private final BackupService backup;
    private final MutexService mutex;
    private final MarketService market;
    private final FailureDetector failureDetector;
    private final HeartbeatService heartbeat;

    private volatile boolean running;
    private volatile ServerSocket serverSocket;
    private volatile List<PeerInfo> neighbors = new CopyOnWriteArrayList<>();
    private volatile String neighborSignature;

    public Node(ConfigLoader.Config config) {
        this.config = config;
        this.self = new PeerInfo(config.ip, config.port);
        this.search = new SearchService(this);
        this.subscriptions = new SubService(this);
        this.backup = new BackupService(this);
        this.mutex = new MutexService(this);
        this.market = new MarketService(this);
        this.search.setMarket(market);
        this.failureDetector = new FailureDetector(this);
        this.heartbeat = new HeartbeatService(this, failureDetector);
    }

    public void start() {
        running = true;
        startServer();
        registerViaBootstrap();
        rebuildTopology();
        scheduler.scheduleWithFixedDelay(heartbeat, 1000, 1000, TimeUnit.MILLISECONDS);
    }

    public void runConsole() {
        Scanner scanner = new Scanner(System.in);
        while (running && scanner.hasNextLine()) {
            String line = scanner.nextLine().trim();
            if (line.isEmpty()) {
                continue;
            }
            try {
                ConsoleCommand.parse(this, line).execute();
            } catch (Exception e) {
                System.out.println("[ERR] " + e.getMessage());
            }
        }
    }

    private void startServer() {
        workers.submit(() -> {
            try (ServerSocket socket = new ServerSocket(config.port)) {
                serverSocket = socket;
                while (running) {
                    Socket client = socket.accept();
                    workers.submit(() -> handleConnection(client));
                }
            } catch (Exception e) {
                if (running) {
                    System.out.println("[ERR] server:" + e.getMessage());
                }
            }
        });

        long deadline = System.currentTimeMillis() + 1500;
        while (serverSocket == null && System.currentTimeMillis() < deadline) {
            sleep(20);
        }
    }

    private void handleConnection(Socket socket) {
        try (socket;
             ObjectInputStream in = new ObjectInputStream(socket.getInputStream());
             ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream())) {
            Message response = handle((Message) in.readObject());
            out.writeObject(response);
            out.flush();
        } catch (Exception ignored) {
            // Broken peer connections are handled by heartbeat/failure detection.
        }
    }

    private Message handle(Message request) {
        if (request == null || request.type == null) {
            return Message.error("empty message");
        }
        if (request.sender != null && !request.sender.equals(self)) {
            rememberPeer(request.sender);
            noteAlive(request.sender);
        }

        return switch (request.type) {
            case JOIN -> handleJoin(request);
            case MEMBERSHIP_UPDATE -> handleMembershipUpdate(request);
            case LEAVE -> handleLeave(request);
            case ROUTE -> handleRoute(request);
            case PING -> new Message(MessageType.PONG);
            case CHECK_NODE -> failureDetector.handleCheckNode(request);
            case INDEX_ITEM -> search.handleIndexItem(request);
            case REPLICATE_ITEM -> backup.handleReplicate(request);
            case TRANSFER_ITEMS -> market.handleTransferItems(request);
            case SEARCH -> search.handleSearch(request);
            case SUBSCRIBE -> subscriptions.handleSubscribe(request);
            case NOTIFY -> subscriptions.handleNotify(request);
            case BUY_APPLY -> market.handleBuyApply(request);
            case MUTEX_REQUEST -> mutex.handleRequest(request);
            case MUTEX_REPLY -> mutex.handleReply(request);
            default -> Message.error("unsupported " + request.type);
        };
    }

    private void registerViaBootstrap() {
        Message request = new Message(MessageType.BOOTSTRAP_REGISTER);
        request.sender = self;
        try {
            Message response = sendDirect(new PeerInfo(config.bootstrapIp, config.bootstrapPort), request);
            if (response != null && response.peer != null && !response.peer.equals(self)) {
                join(response.peer);
            }
        } catch (Exception e) {
            System.out.println("[WARN] bootstrap_unavailable");
        }
    }

    private void join(PeerInfo contact) {
        Message request = new Message(MessageType.JOIN);
        request.sender = self;
        try {
            Message response = sendDirect(contact, request);
            if (response != null && response.peers != null) {
                response.peers.forEach(this::rememberPeer);
            }
            rememberPeer(contact);
            rebuildTopology();
            broadcastMembership();
        } catch (Exception e) {
            System.out.println("[WARN] join_failed " + contact.address());
        }
    }

    private Message handleJoin(Message request) {
        rememberPeer(request.sender);
        Message response = new Message(MessageType.JOIN_REPLY);
        response.ok = true;
        response.peers = allPeersIncludingSelf();
        workers.submit(this::broadcastMembership);
        return response;
    }

    private Message handleMembershipUpdate(Message request) {
        if (request.requestId != null && !seenMembership.add(request.requestId + ":" + self.id)) {
            return Message.ack();
        }
        if (request.peers != null) {
            request.peers.forEach(this::rememberPeer);
        }
        rebuildTopology();
        backup.replicateAllLocalItems();
        search.indexAllLocalItems();
        forwardMembership(request);
        return Message.ack();
    }

    private Message handleLeave(Message request) {
        if (request.requestId != null && !seenMembership.add(request.requestId + ":" + self.id)) {
            return Message.ack();
        }
        PeerInfo leaving = request.peer != null ? request.peer : request.sender;
        if (leaving != null) {
            removePeer(leaving.id);
        }
        forwardLeave(request);
        return Message.ack();
    }

    private Message handleRoute(Message request) {
        if (request.target == null && isResponsibleForKey(request.targetId)) {
            return handle(request.inner);
        }
        if (request.targetId == self.id || (request.target != null && request.target.equals(self))) {
            return handle(request.inner);
        }
        request.visited.add(self.id);
        PeerInfo next = nextHop(request.targetId, request.visited);
        if (next == null) {
            return Message.error("route unreachable");
        }
        try {
            return sendDirect(next, request);
        } catch (Exception e) {
            evaluateFailure(next, System.currentTimeMillis());
            return Message.error("route failed");
        }
    }

    public Message sendToPeer(PeerInfo target, Message message) {
        if (target == null) {
            return Message.error("target missing");
        }
        if (target.equals(self)) {
            return handle(message);
        }
        if (message.sender == null) {
            message.sender = self;
        }

        boolean known = peers.containsKey(target.id);
        if (!known || isNeighbor(target)) {
            return sendDirect(target, message);
        }

        Message route = new Message(MessageType.ROUTE);
        route.sender = self;
        route.target = target;
        route.targetId = target.id;
        route.inner = message;
        route.visited.add(self.id);
        PeerInfo next = nextHop(target.id, route.visited);
        if (next == null) {
            return sendDirect(target, message);
        }
        return sendDirect(next, route);
    }

    public Message sendToKey(int key, Message message) {
        if (isResponsibleForKey(key)) {
            return handle(message);
        }
        if (message.sender == null) {
            message.sender = self;
        }
        Message route = new Message(MessageType.ROUTE);
        route.sender = self;
        route.targetId = key;
        route.inner = message;
        route.visited.add(self.id);
        PeerInfo next = nextHop(key, route.visited);
        if (next == null) {
            return Message.error("key route unreachable");
        }
        return sendDirect(next, route);
    }

    public Message sendDirect(PeerInfo target, Message message) {
        if (message.sender == null) {
            message.sender = self;
        }
        artificialDelay();
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(target.ip, target.port), 1200);
            socket.setSoTimeout(Math.max(4000, config.strongFailureMs));
            try (ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
                 ObjectInputStream in = new ObjectInputStream(socket.getInputStream())) {
                out.writeObject(message);
                out.flush();
                Message response = (Message) in.readObject();
                noteAlive(target);
                return response;
            }
        } catch (Exception e) {
            throw new IllegalStateException("send failed to " + target.address(), e);
        }
    }

    public void stop() {
        running = false;
        transferItemsToSuccessor();
        Message leave = new Message(MessageType.LEAVE);
        leave.sender = self;
        leave.peer = self;
        leave.requestId = UUID.randomUUID().toString();
        leave.visited.add(self.id);
        for (PeerInfo peer : neighbors) {
            try {
                sendDirect(peer, leave);
            } catch (Exception ignored) {
            }
        }
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (Exception ignored) {
        }
        scheduler.shutdownNow();
        workers.shutdownNow();
    }

    public void broadcastMembership() {
        Message update = new Message(MessageType.MEMBERSHIP_UPDATE);
        update.sender = self;
        update.requestId = UUID.randomUUID().toString();
        update.peers = allPeersIncludingSelf();
        update.visited.add(self.id);
        for (PeerInfo peer : neighbors) {
            workers.submit(() -> {
                try {
                    sendDirect(peer, update);
                } catch (Exception ignored) {
                }
            });
        }
    }

    public void rememberPeer(PeerInfo peer) {
        if (peer == null || peer.ip == null || peer.equals(self)) {
            return;
        }
        PeerInfo previous = peers.putIfAbsent(peer.id, peer);
        lastSeen.putIfAbsent(peer.id, System.currentTimeMillis());
        if (previous == null) {
            rebuildTopology();
        }
    }

    public void removePeer(int peerId) {
        peers.remove(peerId);
        lastSeen.remove(peerId);
        suspects.remove(peerId);
        rebuildTopology();
    }

    public void noteAlive(PeerInfo peer) {
        lastSeen.put(peer.id, System.currentTimeMillis());
        suspects.remove(peer.id);
    }

    public void evaluateFailure(PeerInfo peer, long now) {
        failureDetector.evaluateFailure(peer, now);
    }

    public long lastSeenOrSet(int peerId, long now) {
        return lastSeen.computeIfAbsent(peerId, ignored -> now);
    }

    public boolean isSuspect(int peerId) {
        return suspects.contains(peerId);
    }

    public void markSuspect(int peerId) {
        suspects.add(peerId);
    }

    public boolean isStrongFailed(int peerId) {
        return strongFailed.contains(peerId);
    }

    public boolean markStrongFailed(int peerId) {
        return strongFailed.add(peerId);
    }

    public boolean knowsPeer(int peerId) {
        return peers.containsKey(peerId);
    }

    public PeerInfo peer(int peerId) {
        return peers.get(peerId);
    }

    public List<PeerInfo> allPeersIncludingSelf() {
        List<PeerInfo> all = new ArrayList<>(peers.values());
        all.add(self);
        all.sort(Comparator.naturalOrder());
        return all;
    }

    public List<PeerInfo> alivePeers() {
        return peers.values().stream()
                .filter(peer -> !strongFailed.contains(peer.id))
                .sorted()
                .collect(Collectors.toCollection(ArrayList::new));
    }

    public List<PeerInfo> neighbors() {
        return new ArrayList<>(neighbors);
    }

    public List<PeerInfo> successors(int count) {
        List<PeerInfo> all = allPeersIncludingSelf();
        List<PeerInfo> result = new ArrayList<>();
        if (all.size() <= 1) {
            return result;
        }
        int index = indexOf(all, self.id);
        for (int step = 1; step < all.size() && result.size() < count; step++) {
            PeerInfo peer = all.get((index + step) % all.size());
            if (!peer.equals(self) && !strongFailed.contains(peer.id)) {
                result.add(peer);
            }
        }
        return result;
    }

    public boolean isImmediateSuccessor(int failedId, int candidateId, List<PeerInfo> all) {
        if (all.size() <= 1) {
            return false;
        }
        all.sort(Comparator.naturalOrder());
        PeerInfo successor = firstAtOrAfter(all, (failedId + 1) % ID_SPACE);
        return successor != null && successor.id == candidateId;
    }

    public ConfigLoader.Config config() {
        return config;
    }

    public PeerInfo self() {
        return self;
    }

    public ExecutorService workers() {
        return workers;
    }

    public boolean isRunning() {
        return running;
    }

    public MarketService market() {
        return market;
    }

    public SearchService search() {
        return search;
    }

    public SubService subscriptions() {
        return subscriptions;
    }

    public BackupService backup() {
        return backup;
    }

    public MutexService mutex() {
        return mutex;
    }

    private void rebuildTopology() {
        List<PeerInfo> all = allPeersIncludingSelf();
        List<PeerInfo> nextNeighbors = computeNeighbors(all);
        String signature = nextNeighbors.stream()
                .map(peer -> Integer.toString(peer.id))
                .collect(Collectors.joining(","));
        neighbors = new CopyOnWriteArrayList<>(nextNeighbors);
        if (!signature.equals(neighborSignature)) {
            neighborSignature = signature;
            System.out.println("[SYS-NEIGHBORS] my_id:" + self.id + " neighbors:" + signature);
        }
    }

    private List<PeerInfo> computeNeighbors(List<PeerInfo> all) {
        if (all.size() <= 1) {
            return List.of();
        }
        Map<Integer, PeerInfo> selected = new LinkedHashMap<>();
        int index = indexOf(all, self.id);
        selected.put(all.get((index + 1) % all.size()).id, all.get((index + 1) % all.size()));
        selected.put(all.get((index - 1 + all.size()) % all.size()).id, all.get((index - 1 + all.size()) % all.size()));

        int fingerCount = Math.max(1, (int) Math.ceil(Math.log(all.size()) / Math.log(2)));
        for (int i = 0; i <= fingerCount && i < 16; i++) {
            int start = (self.id + (1 << i)) % ID_SPACE;
            PeerInfo finger = firstAtOrAfter(all, start);
            if (finger != null && !finger.equals(self)) {
                selected.put(finger.id, finger);
            }
        }
        return selected.values().stream().sorted().collect(Collectors.toList());
    }

    private PeerInfo successor() {
        List<PeerInfo> all = allPeersIncludingSelf();
        if (all.size() <= 1) {
            return null;
        }
        int index = indexOf(all, self.id);
        return all.get((index + 1) % all.size());
    }

    private boolean isResponsibleForKey(int key) {
        PeerInfo responsible = firstAtOrAfter(allPeersIncludingSelf(), key);
        return responsible != null && responsible.equals(self);
    }

    private PeerInfo nextHop(int targetId, Set<Integer> visited) {
        PeerInfo exactNeighbor = neighbors.stream()
                .filter(peer -> peer.id == targetId)
                .filter(peer -> !visited.contains(peer.id))
                .findFirst()
                .orElse(null);
        if (exactNeighbor != null) {
            return exactNeighbor;
        }

        int targetDistance = clockwiseDistance(self.id, targetId);
        PeerInfo best = null;
        int bestDistance = -1;
        for (PeerInfo peer : neighbors) {
            if (visited.contains(peer.id)) {
                continue;
            }
            int distance = clockwiseDistance(self.id, peer.id);
            if (distance > 0 && distance < targetDistance && distance > bestDistance) {
                best = peer;
                bestDistance = distance;
            }
        }
        if (best != null) {
            return best;
        }
        return neighbors.stream()
                .filter(peer -> !visited.contains(peer.id))
                .min(Comparator.comparingInt(peer -> clockwiseDistance(self.id, peer.id)))
                .orElse(null);
    }

    private boolean isNeighbor(PeerInfo peer) {
        return neighbors.stream().anyMatch(peer::equals);
    }

    private PeerInfo firstAtOrAfter(List<PeerInfo> all, int id) {
        for (PeerInfo peer : all) {
            if (peer.id >= id) {
                return peer;
            }
        }
        return all.isEmpty() ? null : all.get(0);
    }

    private int indexOf(List<PeerInfo> all, int id) {
        for (int i = 0; i < all.size(); i++) {
            if (all.get(i).id == id) {
                return i;
            }
        }
        return 0;
    }

    private int clockwiseDistance(int from, int to) {
        return Math.floorMod(to - from, ID_SPACE);
    }

    private void transferItemsToSuccessor() {
        PeerInfo successor = successor();
        Collection<Item> owned = market.allItems();
        if (successor == null || owned.isEmpty()) {
            return;
        }
        Message transfer = new Message(MessageType.TRANSFER_ITEMS);
        transfer.sender = self;
        transfer.items.addAll(owned);
        try {
            sendToPeer(successor, transfer);
        } catch (Exception ignored) {
        }
    }

    private void forwardMembership(Message update) {
        Set<Integer> visited = new HashSet<>(update.visited);
        visited.add(self.id);
        for (PeerInfo neighbor : neighbors) {
            if (visited.contains(neighbor.id)) {
                continue;
            }
            Message next = new Message(MessageType.MEMBERSHIP_UPDATE);
            next.sender = self;
            next.requestId = update.requestId;
            next.peers = update.peers;
            next.visited = new HashSet<>(visited);
            workers.submit(() -> {
                try {
                    sendDirect(neighbor, next);
                } catch (Exception ignored) {
                }
            });
        }
    }

    private void forwardLeave(Message leave) {
        Set<Integer> visited = new HashSet<>(leave.visited);
        visited.add(self.id);
        for (PeerInfo neighbor : neighbors) {
            if (visited.contains(neighbor.id)) {
                continue;
            }
            Message next = new Message(MessageType.LEAVE);
            next.sender = self;
            next.peer = leave.peer;
            next.requestId = leave.requestId;
            next.visited = new HashSet<>(visited);
            workers.submit(() -> {
                try {
                    sendDirect(neighbor, next);
                } catch (Exception ignored) {
                }
            });
        }
    }

    private void artificialDelay() {
        if (config.artificialDelayMs <= 0) {
            return;
        }
        sleep(ThreadLocalRandom.current().nextInt(config.artificialDelayMs + 1));
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
