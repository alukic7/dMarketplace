package model;

import java.io.Serial;
import java.io.Serializable;

public class Item implements Serializable {
    @Serial
    private static final long serialVersionUID = 1L;

    public String itemId;
    public String name;
    public int quantity;
    public PeerInfo owner;

    public Item() {
    }

    public Item(String itemId, String name, int quantity, PeerInfo owner) {
        this.itemId = itemId;
        this.name = name;
        this.quantity = quantity;
        this.owner = owner;
    }

    public Item copy() {
        return new Item(itemId, name, quantity, owner);
    }
}
