# grpc-hydrant

![grpc-hydrant: the pump appends to one journal, each shard thread reads it once and queues an entry per stream, and each stream frames its own messages over HTTP/2](docs/overview.svg)

The pump appends every event to one journal. Each shard thread reads it once through its own port and queues a 16-byte entry for each subscribed stream. Each stream frames its own messages over HTTP/2, and a stream whose queue fills reads the journal on its own, so no client holds back another.

grpc-hydrant serves a hydrant event stream to gRPC clients. It works with any hydrant event as it is, and with your own wire format once you implement one trait.

Diagrams, one mechanism each:

- [Slow stream](docs/slow-client.svg): a full queue replays from the journal, and when a stream is closed or reset.
- [Stream end and resume](docs/stream-end-and-resume.svg): each close's gRPC status, and the position a client resumes from.
- [Framing](docs/framing-and-zero-copy.svg): the bytes of one message, and when a payload goes by reference.
- [Admission and TLS](docs/admission-and-tls.svg): from accept to a session, and the AES-GCM key budget.
- [Shard scheduling](docs/shard-scheduling.svg): when a shard thread drains, spins, parks or sleeps.

## Features

- One call serves an events directory until SIGINT or SIGTERM, then drains and returns.
- Every client receives every event. A client can replay from any position the journal still holds.
- A closed stream tells the client the position to resume from.
- A large payload is sent by reference to the journal, not copied, unless the client asked for compression.
- gzip and zstd compression, and the standard gRPC health service.
- A client for the default wire format.

## Usage

Serve the events a `Publisher<Message>` writes to `/tmp/events`:

```rust
use grpc_hydrant::Server;

Server::<Message>::serve(Path::new("/tmp/events"), "127.0.0.1:9000".parse()?)?;
```

Receive them:

```rust
use grpc_hydrant::client::Client;

let mut client = Client::<Message>::connect("http://127.0.0.1:9000").await?;
let mut updates = client.subscribe(None).await?;
while let Some(update) = updates.next().await? {
    println!("{} {}", update.header.id, update.payload.escape_ascii());
}
```

Pass `Some(position)` to `subscribe` to replay from that position. A position is what the event's `position()` returns. A replay can start no earlier than one past the position of the first event the server read, nor earlier than the oldest position the journal still holds, and a request for an earlier one is refused with the position to use. Before the server has read an event, every replay is refused. A stream replays once: `from` on a later `Subscribe` message of the same stream is ignored, so a replay from another position takes a new stream. [`hydrant/examples/grpc`](../hydrant/examples/grpc) runs both.

Clients in other languages use this service:

```proto
syntax = "proto3";
package hydrant;

service Events {
  rpc Subscribe(stream Subscribe) returns (stream Update);
}

message Subscribe {
  optional uint64 from = 1;
}

message Update {
  bytes header = 1;
  bytes payload = 2;
}
```

`header` is the wincode encoding of the event header. An empty `Update` is a keepalive ping. When the server closes a stream, the `x-hydrant-resume` trailer holds the position to resume from. When no replay is complete it has no trailer, and the status ends with `, no replay is complete`.

## Your own wire format

Implement `Protocol` for a type, then start it with `serve::start`:

```rust
impl Protocol for MyWire {
    type Router = MyRouter;
    type Request = MySubscribeRequest;
    type Limits = ();

    const SUBSCRIBE: &'static str = "/my.Service/Subscribe";
    // the other names and status texts

    fn parse(request: MySubscribeRequest, _: &()) -> Result<Asked<Self>, Status> { ... }
    fn record<F: Framing>(frames: &mut F, subscription: &MySubscription, event: EventRef<'_, MyEvent>, mask: u64) { ... }
    fn ping<F: Framing>(frames: &mut F) { ... }
    // nothing, unary
}

let server = serve::start::<MyWire>(source, shutdown, config)?;
server.join()?;
```

`Router` picks which subscriber gets which event, `parse` turns a request into a subscription, and `record` writes one event to the frames. [`src/events.rs`](src/events.rs) is the short example. [`solana-hydrant`](../solana-hydrant) is the full one: it serves Yellowstone gRPC this way.

## License

Apache-2.0
