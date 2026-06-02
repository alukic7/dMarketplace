package ft;

import model.Item;
import model.Message;
import model.MessageType;
import model.PeerInfo;
import node.Node;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

public class BackupService {
    private static final int REPLICA_COUNT = 2;

    private final Node node;
    private final ConcurrentMap<String, Item> backupItems = new ConcurrentHashMap<>();

    public BackupService(Node node) {
        this.node = node;
    }

    public Message handleReplicate(Message request) {
        for (Item item : request.items) {
            backupItems.put(item.itemId, item.copy());
        }
        return Message.ack();
    }

    public void replicateItem(Item item) {
        for (PeerInfo backup : node.successors(REPLICA_COUNT)) {
            Message request = new Message(MessageType.REPLICATE_ITEM);
            request.sender = node.self();
            request.items.add(item.copy());
            try {
                node.sendToPeer(backup, request);
            } catch (Exception e) {
                node.evaluateFailure(backup, System.currentTimeMillis());
            }
        }
    }

    public void replicateAllLocalItems() {
        node.market().allItems().forEach(this::replicateItem);
    }

    public List<PeerInfo> heartbeatTargets() {
        Map<Integer, PeerInfo> targets = new LinkedHashMap<>();
        for (PeerInfo neighbor : node.neighbors()) {
            targets.put(neighbor.id, neighbor);
        }
        for (Item replica : backupItems.values()) {
            if (replica.owner != null && !replica.owner.equals(node.self())) {
                targets.put(replica.owner.id, replica.owner);
            }
        }
        return new ArrayList<>(targets.values());
    }

    public void takeoverOrphanedReplicas() {
        Set<Integer> owners = backupItems.values().stream()
                .filter(item -> item.owner != null)
                .map(item -> item.owner.id)
                .filter(ownerId -> ownerId != node.self().id)
                .filter(ownerId -> !node.knowsPeer(ownerId))
                .collect(Collectors.toCollection(HashSet::new));
        for (int ownerId : owners) {
            if (node.isImmediateSuccessor(ownerId, node.self().id, node.allPeersIncludingSelf())) {
                takeover(ownerId);
            }
        }
    }

    public void removeBackup(String itemId) {
        backupItems.remove(itemId);
    }

    private void takeover(int failedNodeId) {
        List<String> taken = new ArrayList<>();
        for (Item replica : new ArrayList<>(backupItems.values())) {
            if (replica.owner != null && replica.owner.id == failedNodeId) {
                Item owned = node.market().promoteReplica(replica);
                taken.add(owned.itemId);
            }
        }
        if (!taken.isEmpty()) {
            taken.sort(String::compareTo);
            System.out.println("[SYS-BACKUP-TAKEOVER] node:" + failedNodeId + " item_ids:" + String.join(",", taken));
            replicateAllLocalItems();
        }
    }
}
