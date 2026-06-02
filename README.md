# PeerMarket

PeerMarket is a decentralized marketplace for buying and selling items. Every user runs as a peer node that stores, searches, replicates, and updates marketplace data through the network.

## Features

- Add new item listings with quantity.
- Search listings through a Chord-style distributed index lookup.
- Subscribe to sellers and receive notifications when they post new items.
- Buy items through a fair Ricart-Agrawala mutex.
- Maintain a Chord-like ring with logarithmic finger neighbors.
- Detect weak and strong failures with heartbeat confirmation.
- Replicate listings to two backup successors and take them over after owner failure.

## Build

```bash
./gradlew compileJava
```

The implementation uses plain Java TCP sockets and Java object serialization. No external runtime library is required.

## Run

Start the bootstrap server:

```bash
java -cp build/classes/java/main:build/resources/main Main bootstrap 4000
```

Start nodes in separate terminals:

```bash
java -cp build/classes/java/main:build/resources/main Main node port=5001 bootstrapPort=4000
java -cp build/classes/java/main:build/resources/main Main node port=5002 bootstrapPort=4000
java -cp build/classes/java/main:build/resources/main Main node port=5003 bootstrapPort=4000
```

Useful faster local-test thresholds:

```bash
java -cp build/classes/java/main:build/resources/main Main node port=5001 bootstrapPort=4000 weakFailureMs=1000 strongFailureMs=2500 artificialDelayMs=20
```

## Node Commands

```txt
list_item [item_id] [name] [quantity]
search [name]
subscribe [ip:port]
buy [item_id] [quantity]
stop
```

Example:

```txt
list_item item1 "Gaming Laptop" 5
search Laptop
subscribe 127.0.0.1:5001
buy item1 2
stop
```
