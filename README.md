# godfs

A fault-tolerant, HDFS-inspired distributed file system written from scratch in Go. No frameworks, no external dependencies, just the standard library and TCP sockets.

I built this as the final lab for *Operating & Distributed Systems* at Universidad Nacional del Sur (2025).

## What it does

Files uploaded to the cluster get split into fixed-size blocks, replicated across multiple storage nodes, and reassembled on download. The system survives node failures: if a datanode dies mid-operation, reads transparently fall back to replicas, and the namenode detects the failure through missed heartbeats.

```
DFS> put report.pdf

📤 Uploading report.pdf...
   ├─ Size: 2.4 MB
   ├─ Blocks: 2458 (1 KB each)
   └─ Replicas: 3
```

## Architecture

```mermaid
flowchart TB
    C[Client / CLI] -->|"metadata ops (put, get, ls, rm)"| N[NameNode]
    C -->|"block transfer (store / read)"| D1[DataNode 1]
    C -->|block transfer| D2[DataNode 2]
    C -->|block transfer| D3[DataNode N]
    D1 -->|"heartbeat every 3 s"| N
    D2 -->|heartbeat| N
    D3 -->|heartbeat| N
    C -.->|spawns| L[LogNode]
    N -.->|logs| L
    D1 -.->|logs| L
```

Four independent processes, communicating over JSON-framed TCP:

| Component | Role |
|---|---|
| **NameNode** | Owns all the metadata: which blocks make up each file and which datanodes hold each replica. Handles registration, monitors liveness, and picks placement targets by load. It never touches the actual file data. |
| **DataNode** | Stores raw blocks on disk. Registers with the namenode on startup, sends heartbeats every 3 seconds, and serves `store`/`read`/`delete` requests directly to clients. |
| **Client** | Interactive REPL (`put`, `get`, `rm`, `ls`, `info`, `status`, `health`). Splits files into blocks, streams them to the datanodes assigned by the namenode, and reassembles them on download. |
| **LogNode** | Tiny TCP log aggregator. Every component ships its log lines here, so you get one chronologically ordered view of the whole cluster. Debugging distributed failures without this is pain. |

### Fault tolerance

- **Heartbeat liveness detection**: datanodes report every 3 seconds; the namenode marks a node offline after 15 seconds of silence, and back online the moment heartbeats resume.
- **Block replication**: each block is stored on `ceil(n/2)` of the `n` online datanodes, placed on the least-loaded nodes first.
- **Replica fallback on read**: if a datanode fails during a `get`, the client silently retries the next replica.
- **Crash-consistent metadata**: file metadata, the datanode registry, and the node counter are persisted as JSON after every mutation, so the namenode can restart and resume where it left off.
- **Identity survives reconnection**: every datanode carries a persistent UUID. A node that comes back with a new address keeps its name, and the namenode rewrites all the block locations that pointed at the old address. A fresh node can also adopt the disk (and blocks) of a dead one.

### Concurrency

Every connection is handled in its own goroutine. Shared state (metadata, datanode registry) is guarded with `sync.RWMutex`, and logging is fire-and-forget so a slow log sink never blocks the data path.

## Running it

Requires Go 1.21+. Each component runs in its own terminal, or its own machine: everything speaks plain TCP and auto-detects the local IP.

```sh
# terminal 1: namenode (prints the addresses to share)
go run namenode/namenode.go

# terminals 2..n: one per datanode
go run datanodes/datanode.go

# last terminal: client (also spawns the lognode)
go run client/client.go
```

Each component asks for the addresses it needs on startup, and the namenode prints exactly what to paste. Files to upload go in `client_data/files/`; downloads land in the same place. `put` moves a file into the cluster (the local copy is removed once the upload is confirmed) and `get` brings it back.

Ports are self-assigned from fixed ranges (client 5xxx, namenode 6xxx, datanodes 7xxx), so multiple datanodes can coexist on one machine without any configuration.

## Design notes & limitations

This is a lab-scale system and some choices are deliberately simple:

- 1 KB block size: absurdly small for production, ideal for watching replication actually do its thing.
- The namenode is a single point of failure (same as classic HDFS before HA existed).
- No re-replication yet: blocks that fall under the replica target when a node dies are served from the surviving replicas, but not copied over to new nodes.
- Trusted-network model: no authentication or encryption on the wire.

## License

MIT
