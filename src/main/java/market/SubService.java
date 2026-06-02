package market;

import model.Item;
import model.Message;
import model.MessageType;
import model.PeerInfo;
import node.Node;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class SubService {
    private final Node node;
    private final Set<PeerInfo> subscribers = ConcurrentHashMap.newKeySet();

    public SubService(Node node) {
        this.node = node;
    }

    public void subscribe(String address) {
        String[] parts = address.split(":");
        require(parts.length == 2, "subscribe expects ip:port");
        PeerInfo target = new PeerInfo(parts[0], Integer.parseInt(parts[1]));
        Message request = new Message(MessageType.SUBSCRIBE);
        request.sender = node.self();
        Message response = node.sendToPeer(target, request);
        if (response == null || !response.ok) {
            System.out.println("[ERR] subscribe_failed");
        }
    }

    public Message handleSubscribe(Message request) {
        if (request.sender != null) {
            subscribers.add(request.sender);
            node.rememberPeer(request.sender);
        }
        return Message.ack();
    }

    public void notifySubscribers(Item item) {
        for (PeerInfo subscriber : subscribers) {
            node.workers().submit(() -> {
                Message notification = new Message(MessageType.NOTIFY);
                notification.sender = node.self();
                notification.itemId = item.itemId;
                try {
                    node.sendToPeer(subscriber, notification);
                } catch (Exception ignored) {
                }
            });
        }
    }

    public Message handleNotify(Message request) {
        if (request.sender != null) {
            System.out.println("[MARKET-NOTIFICATION] node:" + request.sender.id + " posted item_id:" + request.itemId);
        }
        return Message.ack();
    }

    private void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
