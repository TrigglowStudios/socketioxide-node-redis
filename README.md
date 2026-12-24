# socketioxide-node-redis

[![CI](https://github.com/TrigglowStudios/socketioxide-node-redis/actions/workflows/ci.yml/badge.svg)](https://github.com/TrigglowStudios/socketioxide-node-redis/actions/workflows/ci.yml)

A Redis adapter for [`socketioxide`](https://github.com/Totodore/socketioxide) that shares its rooms with
[Socket.IO](https://socket.io) servers of Node.js. It speaks the protocol of
[`@socket.io/redis-adapter`](https://github.com/socketio/socket.io-redis-adapter), so the Node.js servers need no change.

Use it to put a Rust server next to the ones you have, or to replace them one by one. If all your servers are of
`socketioxide`, use its own [`socketioxide-redis`](https://crates.io/crates/socketioxide-redis) instead: it has a protocol
of its own, which Node.js servers don't understand.

## Install

```bash
cargo add socketioxide-node-redis --git https://github.com/TrigglowStudios/socketioxide-node-redis
cargo add socketioxide redis
```

Needs Rust 1.94 or later, and Tokio.

## Use

```rust,no_run
use socketioxide::SocketIo;
use socketioxide::adapter::Emitter;
use socketioxide::extract::SocketRef;
use socketioxide_node_redis::{NodeRedis, NodeRedisAdapter};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let redis = NodeRedis::connect(redis::Client::open("redis://127.0.0.1")?).await?;
let (layer, io) = SocketIo::builder()
    .with_adapter::<NodeRedisAdapter<_>>(redis.clone())
    .build_layer();

// Ready when it can hear the other servers.
io.ns("/", async |socket: SocketRef<NodeRedisAdapter<Emitter>>| {
    socket.join("room1");
})
.await?;

// To the clients of all the servers.
io.to("room1").emit("hello", "from Rust").await?;
# drop(layer); Ok(()) }
```

`NodeRedis::builder` has the options of `createAdapter`: `key` and `request_timeout` (`requestsTimeout`).

### Who is connected

The ids of Node.js sockets don't fit in the `Sid` of `socketioxide`, so its `fetch_sockets` leaves them out. `NodeRedis`
finds the sockets of all the servers, with their rooms and their `socket.data`:

```rust,no_run
# async fn run(redis: socketioxide_node_redis::NodeRedis) -> Result<(), Box<dyn std::error::Error>> {
for socket in redis.sockets("/", ["room1"]).await? {
    println!("{} is in {:?}: {}", socket.id, socket.rooms, socket.data);
}
# Ok(()) }
```

The Node.js servers find the Rust ones with their own `fetchSockets()`. To give them something in `socket.data`:

```rust,no_run
# fn run(redis: socketioxide_node_redis::NodeRedis) {
redis.socket_data(|namespace, id| serde_json::json!({ "server": "rust" }));
# }
```

## What works

In both directions, between servers of Node.js and of Rust:

- Emitting to everyone, to rooms, to one socket by its id, and `except`, with binary data and `volatile`.
- `emitWithAck` and `emit_with_ack`.
- `socketsJoin`, `socketsLeave`, `disconnectSockets` and `fetchSockets`, and `join`, `leave`, `disconnect` and `rooms`.
- If the connection to Redis is lost, it opens again by itself.

## Limits

- Only the classic adapter (`createAdapter`), not the sharded or Redis Streams ones.
- `serverSideEmit` is ignored: `socketioxide` has no such thing.
- `disconnectSockets(true)` from Node.js takes the sockets of Rust out of the namespace, but their connection stays open.
- `emit_with_ack` gives `Sid::ZERO` as the id of the clients of other servers, which don't say it, and only the first
  argument of what they answer. Those that don't answer in time are left out, without an error.
- A date from Node.js arrives as text, as `JSON.stringify` writes it.
- A socket of Rust joins a room named after its id when a server first uses that id as a room, as in Node.js.
- One `NodeRedis` is for one `SocketIo`.
- Redis pub/sub keeps nothing: what is sent while a server is disconnected from Redis is lost for its clients.
- Whoever can publish in that Redis can send anything to your clients, as with the Node.js adapter.

## Tests

`interop/` runs two servers of Rust and two of Node.js that share a Redis:

```bash
cargo test
cargo build --examples
cd interop && npm install && npm test
```

Set `REDIS_URL` if Redis isn't on `redis://127.0.0.1:6379`, and `SHOW=1` to see what the Rust servers log.

## Contributing

Issues and pull requests are welcome. Please add a case to `interop/interop.test.mjs` for what you change.

## License

MIT. See the `LICENSE` file.
