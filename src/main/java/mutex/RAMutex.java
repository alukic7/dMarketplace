package mutex;

import model.PeerInfo;

import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.function.IntPredicate;

public class RAMutex {
    private boolean requesting;
    private boolean inCriticalSection;
    private int requestClock = Integer.MAX_VALUE;
    private final Set<Integer> waitingFor = new HashSet<>();
    private final Set<PeerInfo> deferred = new HashSet<>();

    public synchronized void beginRequest(int timestamp, Collection<PeerInfo> peers) {
        requesting = true;
        inCriticalSection = false;
        requestClock = timestamp;
        waitingFor.clear();
        for (PeerInfo peer : peers) {
            waitingFor.add(peer.id);
        }
    }

    public synchronized Set<Integer> waitForReplies(IntPredicate strongFailed) {
        waitingFor.removeIf(strongFailed::test);
        if (waitingFor.isEmpty()) {
            inCriticalSection = true;
            return Set.of();
        }
        try {
            wait(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("mutex interrupted");
        }
        return new HashSet<>(waitingFor);
    }

    public synchronized boolean shouldGrant(int remoteClock, int remoteId, int localId) {
        boolean remoteBeforeLocal = remoteClock < requestClock
                || (remoteClock == requestClock && remoteId < localId);
        return !inCriticalSection && (!requesting || remoteBeforeLocal);
    }

    public synchronized void defer(PeerInfo peer) {
        deferred.add(peer);
    }

    public synchronized Set<PeerInfo> release() {
        requesting = false;
        inCriticalSection = false;
        Set<PeerInfo> copy = new HashSet<>(deferred);
        deferred.clear();
        notifyAll();
        return copy;
    }

    public synchronized void markReply(int peerId) {
        waitingFor.remove(peerId);
        notifyAll();
    }

    public synchronized void unblockPeer(int peerId) {
        waitingFor.remove(peerId);
        deferred.removeIf(peer -> peer.id == peerId);
        notifyAll();
    }
}
