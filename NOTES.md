# Lab 2 · Logical clocks

**Team** — Bek Marat (solo)

## How to run my image

Run these commands from the root of the fork on `main`. The image tag is the full commit SHA. Compose starts three nodes on ports 8001, 8002 and 8003.

```bash
export IMAGE="ghcr.io/bek20070208/cdc-lab2:$(git rev-parse HEAD)"
docker compose pull
docker compose up -d
curl --retry 8 --retry-connrefused -fsS http://127.0.0.1:8001/health
docker compose down
```

## One design decision

I gave each peer a separate FIFO queue and a background sender. If C is offline, A can still answer the client and send messages to B. The sender retries the same sequence number until it gets a reply. If a reply is lost, the receiver can acknowledge a retry without adding a second chat message or crediting a transfer twice. Transfers and snapshot markers share the queue, so a marker cannot pass money sent before it.

## A bug and its fix

In `test_causal_order`, the link from A to C was cut. B received A's question and replied. C showed the answer while its log was still missing the question. FIFO only guaranteed order on a single link.

I [fixed causal delivery](https://github.com/Bek20070208/cdc-lab2/commit/eb9c15918dd154c0f2ab31781ddabb2d5501bd11) by sending the number of messages already visible from each author. C holds the reply until its log covers those counts. Waiting does not advance either clock. When the missing question arrives, C displays it first and then releases the reply.
