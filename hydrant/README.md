# hydrant

![hydrant's shared ring: publisher threads write cells into a shaq ring, the daemon appends each update once to a sealed memfd journal, and readers on the same machine map it read-only](docs/ring.svg)

Publisher threads write cells into a shared-memory ring. The daemon reads them and appends each update once to a sealed memfd journal. Readers on the same machine find it through links in the share dir and map it read-only: no socket, no serialisation. An idle reader either spins on its own core or parks on a futex that the daemon wakes through the bell.

hydrant is the core crate. A `Publisher` copies an event, a fixed-size header and a payload, into a shared-memory ring and returns without waiting for any reader. One pump thread reads the ring, puts the events of every publishing thread in one order and appends them to a journal. A `Subscriber` follows the journal from another process of the same machine. Behind the `tokio` feature, shards and an acceptor serve one journal to many network sessions. [`hydrant-grpc`](../hydrant-grpc) and [`hydrant-rdma`](../hydrant-rdma) carry it to other machines.

Diagrams, one mechanism each:

- [Lanes to journal](docs/lanes-to-journal.svg): cells assembled per lane, ordered by publish time, every loss a gap.
- [Journal layout](docs/journal-layout.svg): the memfd's control region, segments and large area.
- [Attach](docs/attach.svg): the checks a reader makes before it trusts the share dir.
- [Follower read](docs/follower-read.svg): copy, re-check, then trust.
- [Park and wake](docs/park-and-wake.svg): why a parked reader never misses a wake-up.
- [Ring reader restart](docs/ring-reader-restart.svg): when a restarted daemon takes the ring's slot back.

## Features

- Publishing copies the event into shared memory and returns. It never waits for a reader.
- Readers on the same machine map the journal: no socket, no serialisation.
- A reader can replay recent events, and one that missed events is told exactly where.
- The journal keeps to a byte budget and evicts the oldest records first.

## Usage

One event type, published and received. The two halves usually run in two processes that name the same events directory:

```rust
use {
    hydrant::{
        Event, Publisher, Received, Receiver,
        wincode::{SchemaRead, SchemaWrite},
    },
    std::path::Path,
};

#[derive(Clone, Copy, PartialEq, SchemaRead, SchemaWrite)]
#[wincode(crate = "hydrant::wincode")]
struct Message {
    id: u64,
}

impl Event for Message {
    const STREAM: &str = "ring.messages";
    const MAX_PAYLOAD: usize = 1024;

    fn position(&self) -> u64 {
        self.id
    }
}

let events = Path::new("/tmp/events");
let mut publisher = Publisher::<Message>::create(events)?;
let mut receiver = Receiver::<Message>::open(events)?;
publisher.publish(&Message { id: 1 }, b"message 1")?;
match receiver.next() {
    Received::Event { header, payload } => println!("{} {}", header.id, payload.escape_ascii()),
    Received::Gap { cause, resume } => eprintln!("missed {cause:?}, resume at {resume}"),
    Received::Lapped { resume } => eprintln!("lapped, resume at {resume:?}"),
    Received::Idle => receiver.park(),
    Received::Ended => {}
}
```

Three runnable examples (Linux, Rust 1.98.1 or later):

- [`examples/ring`](examples/ring): publish events and receive them on the same machine.
- [`examples/grpc`](examples/grpc): serve them to gRPC clients.
- [`examples/rdma`](examples/rdma): serve them to a reader on another machine.

```
cargo run --release -p hydrant --example ring -- publish /tmp/events
cargo run --release -p hydrant --example ring -- receive /tmp/events
cargo run --release -p hydrant --example grpc -- serve /tmp/events 127.0.0.1:9000
cargo run --release -p hydrant --example grpc -- receive 127.0.0.1:9000
```

Notes:

- Run `publish` once per directory. It refuses a directory that already holds a stream. Delete `/tmp/events` to start over.
- Off Linux, hydrant builds and the examples run, but there is no ring (`hydrant::ring::SUPPORTED` is false). Publishing discards every event, so readers get nothing. The examples warn about this.
- On Linux, the `rdma` example needs `libibverbs.so.1` (`libibverbs1` on Debian and Ubuntu) when it exports or reads. It opens the library then, so it builds without it. Its commands are in the [`hydrant-rdma` README](../hydrant-rdma/README.md#usage).
- hydrant is not on crates.io yet. It builds against patched crates, pinned under `[patch.crates-io]` in the workspace's root `Cargo.toml` and listed in [UPSTREAM.md](../UPSTREAM.md). Cargo reads that section only from the root of the workspace being built. If you depend on hydrant by git, copy it into yours until the patches land upstream.

## License

Apache-2.0
