package market;

import model.Item;
import model.Message;
import model.MessageType;
import node.Node;

import java.util.ArrayList;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

public class MarketService {
    private final Node node;
    private final ConcurrentMap<String, Item> items = new ConcurrentHashMap<>();

    public MarketService(Node node) {
        this.node = node;
    }

    public void listItem(String itemId, String name, int quantity) {
        require(quantity >= 0, "quantity must be non-negative");
        Item item = new Item(itemId, name, quantity, node.self());
        items.put(itemId, item);
        System.out.println("[MARKET-LIST] item_id:" + itemId + " name:\"" + quote(name) + "\" qty:" + quantity);
        node.backup().replicateItem(item);
        node.search().indexItem(item);
        node.subscriptions().notifySubscribers(item);
    }

    public void buy(String itemId, int quantity) {
        require(quantity > 0, "quantity must be positive");
        System.out.println("[MUTEX-REQUEST] item_id:" + itemId);
        node.mutex().acquire(itemId);
        System.out.println("[MUTEX-ACQUIRED]");
        try {
            Message result = performBuy(itemId, quantity);
            if (result.ok) {
                System.out.println("[MARKET-BUY-SUCCESS] item_id:" + itemId
                        + " qty_bought:" + quantity + " remaining_qty:" + result.remainingQuantity);
            } else {
                System.out.println("[MARKET-BUY-FAIL] item_id:" + itemId + " reason:OUT_OF_STOCK");
            }
        } finally {
            node.mutex().release(itemId);
            System.out.println("[MUTEX-RELEASED]");
        }
    }

    public Message handleBuyApply(Message request) {
        Message response = new Message(MessageType.BUY_RESULT);
        synchronized (items) {
            Item item = items.get(request.itemId);
            if (item == null || item.quantity < request.quantity) {
                response.ok = false;
                response.reason = "OUT_OF_STOCK";
                return response;
            }
            item.quantity -= request.quantity;
            response.ok = true;
            response.remainingQuantity = item.quantity;
            node.backup().replicateItem(item);
            node.search().indexItem(item);
            return response;
        }
    }

    public Message handleTransferItems(Message request) {
        for (Item item : request.items) {
            Item owned = promoteReplica(item);
            node.search().indexItem(owned);
        }
        node.backup().replicateAllLocalItems();
        return Message.ack();
    }

    public Item promoteReplica(Item replica) {
        Item owned = replica.copy();
        owned.owner = node.self();
        items.put(owned.itemId, owned);
        node.backup().removeBackup(owned.itemId);
        node.search().indexItem(owned);
        return owned;
    }

    public Item localItem(String itemId) {
        Item item = items.get(itemId);
        return item == null ? null : item.copy();
    }

    public Collection<Item> allItems() {
        return items.values().stream()
                .map(Item::copy)
                .collect(Collectors.toCollection(ArrayList::new));
    }

    public Message performBuy(String itemId, int quantity) {
        Item item = findItem(itemId);
        if (item == null || item.owner == null) {
            Message fail = new Message(MessageType.BUY_RESULT);
            fail.ok = false;
            fail.reason = "OUT_OF_STOCK";
            return fail;
        }
        Message request = new Message(MessageType.BUY_APPLY);
        request.sender = node.self();
        request.itemId = itemId;
        request.quantity = quantity;
        return node.sendToPeer(item.owner, request);
    }

    private Item findItem(String itemId) {
        Item local = items.get(itemId);
        if (local != null) {
            return local.copy();
        }
        return node.search().findByItemId(itemId);
    }

    private String quote(String value) {
        return value.replace("\"", "\\\"");
    }

    private void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
