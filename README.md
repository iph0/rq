# rq

[![PkgGoDev](https://pkg.go.dev/badge/github.com/iph0/rq)](https://pkg.go.dev/github.com/iph0/rq/?tab=doc)

RQ (RedQueen) is a Go library for building message queues on top of Redis Streams.
It provides producer, consumer, and administrative APIs for asynchronous message
processing and queue management.

Features include:

- Delayed and batch publishing.
- Explicit acknowledgments (`Ack` / `Nack`), configurable acknowledgment timeouts,
  and automatic redelivery up to a configurable delivery limit.
- Optional message deduplication during publishing using correlation IDs and a
  configurable TTL.
- Message headers, application IDs, and binary payloads.
- Queue grouping and management APIs for inspecting queues, consumers, and messages.
- Background maintenance for cleaning up idle consumers and repairing missing
  queue streams and metadata.

For quick start, see the [producer](examples/producer/producer.go) and
[consumer](examples/consumer/consumer.go) examples.
