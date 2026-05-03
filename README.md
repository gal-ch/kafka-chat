# kafka-chat

A small Node.js project I built to learn Kafka by simulating a chat backend.
Producers act as users sending messages; consumers act as chat servers
delivering them. The Kafka concepts I wanted to make concrete are listed below.

## Stack

- Node.js + [`kafkajs`](https://kafka.js.org/)
- Apache Kafka 3.9 in KRaft mode (no ZooKeeper) via Docker Compose

## Run it

```bash
npm install
npm run kafka:up        # start the broker
npm run topic:create    # create chat-messages (3 partitions, RF=1)
npm run topic:describe  # inspect partition layout

# in one terminal — chat server A
npm run listen -- chat-server A

# in another terminal — chat server B (same group, splits partitions with A)
npm run listen -- chat-server B

# in a third terminal — send messages as different users
npm run send -- alice room42 "hi"
npm run send -- bob   room42 "hello"
npm run send -- carol room3  "different room"
```

## Kafka concepts demonstrated

### Producer side (`producer.js`)
- **Partition key = room ID** → all messages in a room land on the same
  partition, so per-room order is preserved (`hash(key) % numPartitions`).
- **Idempotent producer** (`idempotent: true`) → broker dedupes retries via
  producer ID + per-partition sequence numbers. No duplicates from network
  glitches.
- **`acks: -1`** → wait for all in-sync replicas before confirming the write.
  Strongest durability guarantee Kafka offers.

### Consumer side (`consumer.js`)
- **Consumer groups** → `groupId` is a CLI arg. Two consumers with the same
  group split the topic's partitions; consumers in different groups each see
  every message (scale-out vs fan-out).
- **`fromBeginning: true`** on first join, then resumes from committed offsets
  on subsequent runs.
- **Robust to bad payloads** → malformed JSON is logged and skipped instead of
  crashing the consumer.
- **Graceful shutdown** on SIGINT/SIGTERM via `consumer.disconnect()`.

### Broker side (`docker-compose.yml`)
- KRaft single-node (broker + controller in one process).
- Internal topics (`__consumer_offsets`, transaction log) configured with
  RF=1 because the cluster has only one broker — without this, consumer
  groups silently fail with "group coordinator not available."
- Auto topic creation disabled to force explicit topic management.

## What this scaffolding teaches in interviews

| Question | Where in the code |
|---|---|
| How do you keep messages in a chat room ordered? | `key: roomId` in `producer.js` |
| What's the max read parallelism for a topic? | `partitions = 3` → max 3 active consumers per group |
| What does `acks=all` actually guarantee? | `acks: -1` in `producer.js` + ISR notes below |
| Why isn't `acks=all` enough on its own? | Needs `min.insync.replicas ≥ 2` and RF ≥ 3 (next phase) |
| What happens when a consumer dies? | Group rebalance → surviving consumer inherits its partitions |

## What's intentionally not in this version

This is single-broker, so the durability story is partial. To finish it I plan
to:
- Move to a 3-broker cluster (RF=3, `min.insync.replicas=2`)
- Simulate a broker crash and observe leader election + producer retry
- Add transactions for end-to-end exactly-once
