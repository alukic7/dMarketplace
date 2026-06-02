# 🕸️ PeerMarket

PeerMarket is a decentralized marketplace for buying and selling items. Every user runs as a peer node that stores, searches, replicates, and updates marketplace data through the network.

## Features

- Add new item listings with quantity
- Search listings across the distributed network
- Subscribe to sellers and receive notifications when they post new items
- Buy items using a distributed fair mutex to prevent double-spending
- Organize peers in a distributed topology
- Detect node failures using weak and strong failure thresholds
- Replicate listings to backup nodes so data survives node crashes

## Node Commands

Each node accepts commands from the command line:

```txt
list_item [item_id] [name] [quantity]
search [name]
subscribe [ip:port]
buy [item_id] [quantity]
stop
