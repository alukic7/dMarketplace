package ft;

import model.Message;
import model.MessageType;
import model.PeerInfo;
import node.Node;

public class FailureDetector {
    private final Node node;

    public FailureDetector(Node node) {
        this.node = node;
    }

    public void evaluateFailure(PeerInfo peer, long now) {
        long last = node.lastSeenOrSet(peer.id, now);
        long elapsed = now - last;
        if (elapsed >= node.config().weakFailureMs && !node.isSuspect(peer.id)) {
            if (confirmSuspicion(peer)) {
                node.markSuspect(peer.id);
                System.out.println("[SYS-WEAK-FAIL] node:" + peer.id);
            }
        }
        if (elapsed >= node.config().strongFailureMs && node.isSuspect(peer.id) && node.markStrongFailed(peer.id)) {
            System.out.println("[SYS-STRONG-FAIL] node:" + peer.id);
            node.removePeer(peer.id);
            node.mutex().unblockWaiters(peer.id);
            node.backup().takeoverOrphanedReplicas();
            node.broadcastMembership();
        }
    }

    public Message handleCheckNode(Message request) {
        Message response = new Message(MessageType.CHECK_REPLY);
        response.ok = request.peer != null && !ping(request.peer);
        return response;
    }

    public boolean ping(PeerInfo peer) {
        try {
            Message request = new Message(MessageType.PING);
            request.sender = node.self();
            Message response = node.sendDirect(peer, request);
            return response != null && response.type == MessageType.PONG;
        } catch (Exception e) {
            return false;
        }
    }

    private boolean confirmSuspicion(PeerInfo suspect) {
        PeerInfo checker = node.neighbors().stream()
                .filter(peer -> peer.id != suspect.id)
                .filter(peer -> !node.isSuspect(peer.id))
                .findFirst()
                .orElse(null);
        if (checker == null) {
            return true;
        }
        try {
            Message request = new Message(MessageType.CHECK_NODE);
            request.sender = node.self();
            request.peer = suspect;
            Message response = node.sendDirect(checker, request);
            return response != null && response.type == MessageType.CHECK_REPLY && response.ok;
        } catch (Exception e) {
            return true;
        }
    }
}
