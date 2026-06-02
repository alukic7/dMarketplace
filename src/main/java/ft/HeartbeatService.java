package ft;

import model.PeerInfo;
import node.Node;

public class HeartbeatService implements Runnable {
    private final Node node;
    private final FailureDetector failureDetector;

    public HeartbeatService(Node node, FailureDetector failureDetector) {
        this.node = node;
        this.failureDetector = failureDetector;
    }

    @Override
    public void run() {
        if (!node.isRunning()) {
            return;
        }
        long now = System.currentTimeMillis();
        for (PeerInfo peer : node.backup().heartbeatTargets()) {
            if (node.isStrongFailed(peer.id)) {
                continue;
            }
            if (failureDetector.ping(peer)) {
                node.noteAlive(peer);
            } else {
                failureDetector.evaluateFailure(peer, now);
            }
        }
    }
}
