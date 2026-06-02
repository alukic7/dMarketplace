package mutex;

import model.Message;
import model.MessageType;
import model.PeerInfo;
import node.Node;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class MutexService {
    private final Node node;
    private final LamportClock clock = new LamportClock();
    private final ConcurrentMap<String, RAMutex> states = new ConcurrentHashMap<>();

    public MutexService(Node node) {
        this.node = node;
    }

    public void acquire(String itemId) {
        RAMutex state = states.computeIfAbsent(itemId, ignored -> new RAMutex());
        List<PeerInfo> snapshot = node.alivePeers();
        int timestamp = clock.next();
        state.beginRequest(timestamp, snapshot);

        for (PeerInfo peer : snapshot) {
            node.workers().submit(() -> sendRequest(itemId, timestamp, peer));
        }

        while (node.isRunning()) {
            Set<Integer> waiting = state.waitForReplies(node::isStrongFailed);
            if (waiting.isEmpty()) {
                return;
            }
            retryRequests(itemId, timestamp, waiting);
        }
        throw new IllegalStateException("node stopped");
    }

    public void release(String itemId) {
        RAMutex state = states.computeIfAbsent(itemId, ignored -> new RAMutex());
        for (PeerInfo peer : state.release()) {
            node.workers().submit(() -> {
                Message reply = new Message(MessageType.MUTEX_REPLY);
                reply.sender = node.self();
                reply.itemId = itemId;
                try {
                    node.sendToPeer(peer, reply);
                } catch (Exception ignored) {
                }
            });
        }
    }

    public Message handleRequest(Message request) {
        clock.observe(request.clock);
        RAMutex state = states.computeIfAbsent(request.itemId, ignored -> new RAMutex());
        boolean grant = state.shouldGrant(request.clock, request.sender.id, node.self().id);
        if (grant) {
            Message reply = new Message(MessageType.MUTEX_REPLY);
            reply.sender = node.self();
            reply.itemId = request.itemId;
            return reply;
        }
        if (request.sender != null) {
            state.defer(request.sender);
        }
        Message deferred = Message.ack();
        deferred.ok = false;
        return deferred;
    }

    public Message handleReply(Message request) {
        if (request.sender != null) {
            markReply(request.itemId, request.sender.id);
        }
        return Message.ack();
    }

    public void unblockWaiters(int peerId) {
        for (RAMutex state : states.values()) {
            state.unblockPeer(peerId);
        }
    }

    private void retryRequests(String itemId, int timestamp, Set<Integer> waiting) {
        for (int peerId : waiting) {
            PeerInfo peer = node.peer(peerId);
            if (peer == null || node.isStrongFailed(peerId)) {
                markReply(itemId, peerId);
                continue;
            }
            sendRequest(itemId, timestamp, peer);
        }
    }

    private void sendRequest(String itemId, int timestamp, PeerInfo peer) {
        Message request = new Message(MessageType.MUTEX_REQUEST);
        request.sender = node.self();
        request.itemId = itemId;
        request.clock = timestamp;
        try {
            Message response = node.sendToPeer(peer, request);
            if (response != null && response.type == MessageType.MUTEX_REPLY) {
                markReply(itemId, peer.id);
            }
        } catch (Exception e) {
            node.evaluateFailure(peer, System.currentTimeMillis());
        }
    }

    private void markReply(String itemId, int peerId) {
        states.computeIfAbsent(itemId, ignored -> new RAMutex()).markReply(peerId);
    }
}
