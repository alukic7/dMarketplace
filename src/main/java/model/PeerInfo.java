package model;

import java.io.Serial;
import java.io.Serializable;
import java.util.Objects;

public class PeerInfo implements Serializable, Comparable<PeerInfo> {
    @Serial
    private static final long serialVersionUID = 1L;

    public int id;
    public String ip;
    public int port;

    public PeerInfo() {
    }

    public PeerInfo(String ip, int port) {
        this(hash(ip, port), ip, port);
    }

    public PeerInfo(int id, String ip, int port) {
        this.id = id;
        this.ip = ip;
        this.port = port;
    }

    public static int hash(String ip, int port) {
        return Math.floorMod((ip + ":" + port).hashCode(), 65_536);
    }

    public String address() {
        return ip + ":" + port;
    }

    @Override
    public int compareTo(PeerInfo other) {
        int byId = Integer.compare(id, other.id);
        if (byId != 0) {
            return byId;
        }
        return address().compareTo(other.address());
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof PeerInfo other)) {
            return false;
        }
        return port == other.port && Objects.equals(ip, other.ip);
    }

    @Override
    public int hashCode() {
        return Objects.hash(ip, port);
    }

    @Override
    public String toString() {
        return id + "@" + address();
    }
}
