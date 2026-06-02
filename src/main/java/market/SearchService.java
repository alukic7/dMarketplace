package market;

import model.Item;
import model.Message;
import model.MessageType;
import node.Node;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class SearchService {
    private final Node node;
    private final ConcurrentMap<String, ConcurrentMap<String, Item>> searchIndex = new ConcurrentHashMap<>();
    private MarketService market;

    public SearchService(Node node) {
        this.node = node;
    }

    public void setMarket(MarketService market) {
        this.market = market;
    }

    public void search(String query) {
        Map<String, Item> unique = new LinkedHashMap<>();
        for (String key : searchKeysForQuery(query)) {
            Message response = lookupIndex(key, query);
            if (response == null || !response.ok || response.items == null) {
                continue;
            }
            for (Item item : response.items) {
                if (matches(item, query, null)) {
                    unique.put(item.itemId, item);
                }
            }
        }
        unique.values().stream()
                .sorted(Comparator.comparing(item -> item.itemId))
                .forEach(item -> System.out.println("[MARKET-SEARCH-RESULT] item_id:" + item.itemId
                        + " name:\"" + quote(item.name) + "\" qty:" + item.quantity
                        + " owner_id:" + item.owner.id));
    }

    public Message handleSearch(Message request) {
        Message response = new Message(MessageType.SEARCH_REPLY);
        response.ok = true;
        Map<String, Item> indexed = request.name == null ? null : searchIndex.get(request.name);
        if (indexed != null) {
            for (Item item : indexed.values()) {
                if (matches(item, request.query, request.itemId)) {
                    response.items.add(item.copy());
                }
            }
            return response;
        }
        if (request.itemId != null && !request.itemId.isBlank()) {
            Item local = market.localItem(request.itemId);
            if (local != null) {
                response.items.add(local.copy());
            }
            return response;
        }
        if (request.query != null && !request.query.isBlank()) {
            for (Item item : market.allItems()) {
                if (matches(item, request.query, null)) {
                    response.items.add(item.copy());
                }
            }
        }
        return response;
    }

    public Message handleIndexItem(Message request) {
        if (request.name == null) {
            return Message.error("index key missing");
        }
        ConcurrentMap<String, Item> bucket = searchIndex.computeIfAbsent(request.name, ignored -> new ConcurrentHashMap<>());
        for (Item item : request.items) {
            if (item != null && item.itemId != null) {
                bucket.put(item.itemId, item.copy());
            }
        }
        return Message.ack();
    }

    public void indexItem(Item item) {
        for (String key : itemIndexKeys(item)) {
            Message request = new Message(MessageType.INDEX_ITEM);
            request.sender = node.self();
            request.name = key;
            request.items.add(item.copy());
            Message response = node.sendToKey(hashKey(key), request);
            if (response == null || !response.ok) {
                continue;
            }
        }
    }

    public void indexAllLocalItems() {
        market.allItems().forEach(this::indexItem);
    }

    public Item findByItemId(String itemId) {
        Message request = new Message(MessageType.SEARCH);
        request.sender = node.self();
        request.itemId = itemId;
        request.name = itemIdKey(itemId);
        Message response = node.sendToKey(hashKey(request.name), request);
        if (response == null || response.items == null) {
            return null;
        }
        return response.items.stream()
                .filter(item -> item.itemId.equals(itemId))
                .findFirst()
                .map(Item::copy)
                .orElse(null);
    }

    private Message lookupIndex(String key, String rawQuery) {
        Message request = new Message(MessageType.SEARCH);
        request.sender = node.self();
        request.name = key;
        request.query = rawQuery;
        return node.sendToKey(hashKey(key), request);
    }

    private boolean matches(Item item, String query, String itemId) {
        if (itemId != null && !itemId.isBlank()) {
            return item.itemId.equals(itemId);
        }
        String normalized = normalize(query);
        if (normalized.isBlank()) {
            return true;
        }
        String itemName = normalize(item.name);
        if (itemName.contains(normalized)) {
            return true;
        }
        for (String token : normalized.split("\\s+")) {
            if (!token.isBlank() && itemName.contains(token)) {
                return true;
            }
        }
        return false;
    }

    private List<String> itemIndexKeys(Item item) {
        Set<String> keys = new HashSet<>();
        keys.add(itemIdKey(item.itemId));
        keys.addAll(nameKeys(item.name));
        return new ArrayList<>(keys);
    }

    private List<String> searchKeysForQuery(String query) {
        String normalized = normalize(query);
        if (normalized.isBlank()) {
            return List.of();
        }
        Set<String> keys = new HashSet<>();
        keys.add("name:" + normalized);
        if (!normalized.contains(" ")) {
            keys.add("name-token:" + normalized);
        }
        return new ArrayList<>(keys);
    }

    private List<String> nameKeys(String name) {
        String normalized = normalize(name);
        if (normalized.isBlank()) {
            return List.of();
        }
        Set<String> keys = new HashSet<>();
        keys.add("name:" + normalized);
        for (String token : normalized.split("\\s+")) {
            if (!token.isBlank()) {
                keys.add("name-token:" + token);
            }
        }
        return new ArrayList<>(keys);
    }

    private String itemIdKey(String itemId) {
        return "item:" + normalize(itemId);
    }

    private String normalize(String value) {
        if (value == null) {
            return "";
        }
        return value.toLowerCase(Locale.ROOT).trim().replaceAll("\\s+", " ");
    }

    private int hashKey(String key) {
        return Math.floorMod(key.hashCode(), Node.ID_SPACE);
    }

    private String quote(String value) {
        return value.replace("\"", "\\\"");
    }
}
