# Primary/Backup Key-Value Store

A key-value store in Go that keeps working when its main server crashes. One server (the primary) handles requests and copies each write to a second server (the backup). A monitor service watches both and promotes the backup if the primary stops responding.

I built this for a distributed systems course lab. The starter code, including the RPC helpers, the server loop and the tests, came with the lab.

## How it works

```mermaid
%%{init: {"sequence": {"mirrorActors": false}}}%%
sequenceDiagram
    participant C as Client
    participant M as Monitor
    participant P as Server A (primary)
    participant B as Server B (backup)

    Note over M,B: Both servers ping the monitor every 100 ms
    C->>M: Which server is the primary?
    M-->>C: Server A
    C->>P: Put
    P->>B: Copy the write
    B-->>P: Done
    P-->>C: Done

    Note over P: Server A crashes
    Note over M: 5 pings missed: Server B becomes the primary
    C->>M: Which server is the primary?
    M-->>C: Server B
    C->>B: Get
    B-->>C: Value, still there
```

- **Failure detection:** servers ping the monitor every 100 ms. After 5 missed pings, the monitor treats a server as dead.
- **Failover:** if the primary dies, the monitor promotes the backup. Clients ask the monitor for the new primary and retry.
- **Recovery:** when a new backup joins, the primary sends it a full copy of the data.
- **No duplicate writes:** every request has a unique ID, so a retried write is applied only once.

## Run the example

You need Go 1.22.3 or later on Linux or macOS. There are no other dependencies.

```bash
git clone https://github.com/ZeyadZakaria01/primary-secondary.git
cd primary-secondary/main
go run example_scenario.go
```

The example writes data to one server, adds a backup, kills the primary, and checks that the data is still there:

```text
Working with a single primary server first (without a backup)
Checks passed.
Adding a backup ...
Checks passed.
Killing Primary ...
See if operations will continue normally ...
Checks passed.
```

## Run the tests

```bash
cd kvservice        # from the repository root
go test -v
```

All 9 tests pass, in about 2 minutes. They cover failover, lost requests and replies, concurrent writes, repeated crashes, and reads from an old, disconnected primary.
