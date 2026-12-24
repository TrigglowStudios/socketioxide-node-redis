//! A Socket.IO server that shares its rooms with others, of Node.js or of Rust, through Redis:
//!
//! ```bash
//! cargo run --example server -- 3000 redis://127.0.0.1:6379
//! ```
//!
//! Its clients can join rooms and tell it what to do with the sockets of all the servers. Don't let yours do that: it's
//! here so that `interop/` can try everything.
use serde::Deserialize;
use serde_json::{Value, json};
use socketioxide::SocketIo;
use socketioxide::extract::{AckSender, Data, SocketRef};
use socketioxide_node_redis::{NodeRedis, NodeRedisAdapter};
use std::error::Error;
use std::time::Duration;

type Socket = SocketRef<NodeRedisAdapter<socketioxide::adapter::Emitter>>;
type Io = SocketIo<NodeRedisAdapter<socketioxide::adapter::Emitter>>;

#[derive(Clone, Default, Deserialize)]
#[serde(default)]
struct Auth {
    rooms: Vec<String>,
    data: Value,
}

#[derive(Deserialize)]
#[serde(default)]
struct Order {
    what: String,
    rooms: Vec<String>,
    except: Vec<String>,
    /// The rooms to join or leave.
    these: Vec<String>,
    volatile: bool,
    /// Milliseconds to wait for the acknowledgements.
    wait: u64,
}

impl Default for Order {
    fn default() -> Self {
        let (what, rooms, except, these) = Default::default();
        Order {
            what,
            rooms,
            except,
            these,
            volatile: false,
            wait: 1000,
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let mut args = std::env::args().skip(1);
    let port = args.next().unwrap_or_else(|| "3000".into());
    let url = args
        .next()
        .unwrap_or_else(|| "redis://127.0.0.1:6379".into());

    let redis = NodeRedis::builder(redis::Client::open(url)?)
        .request_timeout(Duration::from_secs(1))
        .connect()
        .await?;
    let (layer, io) = SocketIo::builder()
        .with_adapter::<NodeRedisAdapter<_>>(redis.clone())
        .build_layer();
    // What the others see as `socket.data`.
    let sockets = io.clone();
    redis.socket_data(move |namespace, id| {
        let namespace = sockets.of(namespace);
        let socket = namespace.and_then(|all| all.get_socket(id));
        socket
            .and_then(|s| s.extensions.get::<Auth>())
            .map_or(json!({}), |auth| auth.data)
    });
    for namespace in ["/", "/admin"] {
        let (everyone, redis) = (io.clone(), redis.clone());
        let connected = async move |socket: Socket, Data(auth): Data<Auth>| {
            socket.join(auth.rooms.clone());
            socket.extensions.insert(auth);
            let (everyone, redis) = (everyone.clone(), redis.clone());
            socket.on(
                "order",
                async move |socket: Socket,
                            Data((order, data)): Data<(Order, Value)>,
                            ack: AckSender<_>| {
                    let answer = obey(&everyone, &redis, namespace, &socket, order, data).await;
                    ack.send(&answer.unwrap_or_else(|err| json!({ "error": err })))
                        .ok();
                },
            );
            // With binary data inside.
            socket.on(
                "blob",
                async |socket: Socket, Data(data): Data<rmpv::Value>| {
                    socket.to("all").emit("hi", &data).await.ok();
                },
            );
        };
        // Ready when it can hear the other servers.
        io.ns(namespace, connected).await?;
    }
    let app = axum::Router::new().layer(layer);
    let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{port}")).await?;
    println!("{}", listener.local_addr()?.port());
    axum::serve(listener, app).await?;
    Ok(())
}

async fn obey(
    io: &Io,
    redis: &NodeRedis,
    namespace: &str,
    socket: &Socket,
    order: Order,
    data: Value,
) -> Result<Value, String> {
    let mut to = io.of(namespace).ok_or("no such namespace")?;
    if order.volatile {
        to = to.volatile();
    }
    if !order.rooms.is_empty() {
        to = to.within(order.rooms.clone());
    }
    if !order.except.is_empty() {
        to = to.except(order.except);
    }
    Ok(match &*order.what {
        "emit" => json!(to.emit("hi", &data).await.map_err(said)?),
        "count" => {
            for i in 0..data.as_u64().unwrap_or_default() {
                to.clone().emit("hi", &i).await.map_err(said)?;
            }
            json!(null)
        }
        "emit from me" => json!(
            socket
                .to(order.rooms)
                .emit("hi", &data)
                .await
                .map_err(said)?
        ),
        "ask" => {
            let to = to.timeout(Duration::from_millis(order.wait));
            let mut acks = to
                .emit_with_ack::<_, Value>("question", &data)
                .await
                .map_err(said)?;
            let mut all = vec![];
            while let Some((_, answer)) = futures_util::StreamExt::next(&mut acks).await {
                all.push(answer.map_or_else(|_| "nothing".into(), |answer| answer));
            }
            json!(all)
        }
        "join" => json!(to.join(order.these).await.map_err(said)?),
        "leave" => json!(to.leave(order.these).await.map_err(said)?),
        "disconnect" => json!(to.disconnect().await.map_err(said)?),
        "rooms" => json!(to.rooms().await.map_err(said)?),
        "fetch" => json!(
            to.fetch_sockets()
                .await
                .map_err(said)?
                .iter()
                .map(|s| s.data().id)
                .collect::<Vec<_>>()
        ),
        "sockets" => {
            let all = redis.sockets(namespace, order.rooms).await.map_err(said)?;
            json!(
                all.iter()
                    .map(|s| json!([s.id, s.rooms, s.data]))
                    .collect::<Vec<_>>()
            )
        }
        other => return Err(format!("{other}?")),
    })
}

fn said(err: impl std::fmt::Display) -> String {
    err.to_string()
}
