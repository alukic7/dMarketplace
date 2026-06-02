package model;

import java.io.Serial;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class Message implements Serializable {
    @Serial
    private static final long serialVersionUID = 1L;

    public MessageType type;
    public PeerInfo sender;
    public PeerInfo peer;
    public PeerInfo target;
    public Message inner;
    public String requestId;
    public String itemId;
    public String name;
    public String query;
    public String reason;
    public int quantity;
    public int remainingQuantity;
    public int clock;
    public int targetId;
    public int failedNodeId;
    public boolean ok;
    public List<PeerInfo> peers = new ArrayList<>();
    public List<Item> items = new ArrayList<>();
    public Set<Integer> visited = new HashSet<>();

    public Message() {
    }

    public Message(MessageType type) {
        this.type = type;
    }

    public static Message ack() {
        Message message = new Message(MessageType.ACK);
        message.ok = true;
        return message;
    }

    public static Message error(String reason) {
        Message message = new Message(MessageType.ERROR);
        message.ok = false;
        message.reason = reason;
        return message;
    }
}
