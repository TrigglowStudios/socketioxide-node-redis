#![doc = include_str!("../README.md")]
#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod value;
mod wire;

use futures_util::StreamExt;
use futures_util::stream::{self, FusedStream};
use redis::aio::{ConnectionManager, PubSub};
use redis::{AsyncCommands, RedisError};
use serde::Deserialize;
use serde_json::{Value as Json, json};
use socketioxide_core::adapter::errors::{AdapterError, BroadcastError, SocketError};
use socketioxide_core::adapter::remote::InitRes;
use socketioxide_core::adapter::{
    AckStreamItem, BroadcastFlags, BroadcastOptions, CoreAdapter, CoreLocalAdapter, DefinedAdapter,
    RemoteSocketData, Room, RoomParam, SocketEmitter,
};
use socketioxide_core::packet::{Packet, PacketData};
use socketioxide_core::{Sid, Uid, Value};
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep, timeout_at};
use wire::{Broadcast, EVENT, Request, Response, To, kind};

const FIRST_RETRY: Duration = Duration::from_millis(100);
const LAST_RETRY: Duration = Duration::from_secs(5);

/// What can go wrong between this server and the others.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Redis can't be reached, or refuses a command.
    Redis(RedisError),
    /// The message can't be written for the other servers.
    Encode(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Redis(err) => write!(f, "redis: {err}"),
            Error::Encode(err) => write!(f, "can't write the message: {err}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Redis(err) => Some(err),
            Error::Encode(_) => None,
        }
    }
}

impl From<RedisError> for Error {
    fn from(err: RedisError) -> Self {
        Error::Redis(err)
    }
}

impl From<Error> for AdapterError {
    fn from(err: Error) -> Self {
        AdapterError(Box::new(err))
    }
}

/// A socket of any of the servers.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[non_exhaustive]
pub struct RemoteSocket {
    /// Its id. The ones of Node don't fit in a [`Sid`].
    pub id: String,
    /// The rooms it is in. The first one, in Node, is its own id.
    #[serde(default, deserialize_with = "wire::names")]
    pub rooms: Vec<String>,
    /// `socket.data` in Node; what [`NodeRedis::socket_data`] says in Rust.
    #[serde(default)]
    pub data: Json,
    /// `socket.handshake` in Node. Empty for the ones of Rust.
    #[serde(default)]
    pub handshake: Json,
}

type SocketData = Arc<dyn Fn(&str, Sid) -> Json + Send + Sync>;

/// Someone waiting for what the other servers answer.
struct Waiting {
    answers: mpsc::UnboundedSender<Response>,
    /// Whether this server answers too, as one more.
    with_us: bool,
}

struct Shared {
    client: redis::Client,
    publisher: ConnectionManager,
    key: String,
    request_timeout: Duration,
    socket_data: RwLock<Option<SocketData>>,
    waiting: Mutex<HashMap<String, Waiting>>,
    /// Who this server is for the others.
    uid: OnceLock<Uid>,
}

/// The connection to Redis that all the namespaces share, for
/// [`with_adapter`](https://docs.rs/socketioxide/latest/socketioxide/struct.SocketIoBuilder.html#method.with_adapter).
///
/// Clones are the same one: keep one to call [`socket_data`](Self::socket_data) and [`sockets`](Self::sockets).
#[derive(Clone)]
pub struct NodeRedis(Arc<Shared>);

/// How to connect. See [`NodeRedis::builder`].
#[derive(Debug)]
pub struct Builder {
    client: redis::Client,
    key: String,
    request_timeout: Duration,
}

impl Builder {
    /// The `key` that the Node servers give to `createAdapter`. `socket.io` if they give none.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = key.into();
        self
    }

    /// How long to wait for the other servers to answer (`requestsTimeout`). 5 seconds if not set.
    pub fn request_timeout(mut self, wait: Duration) -> Self {
        self.request_timeout = wait;
        self
    }

    /// Opens the connection used to publish. It opens again by itself if it's lost.
    pub async fn connect(self) -> Result<NodeRedis, Error> {
        let publisher = ConnectionManager::new(self.client.clone()).await?;
        Ok(NodeRedis(Arc::new(Shared {
            client: self.client,
            publisher,
            key: self.key,
            request_timeout: self.request_timeout,
            socket_data: RwLock::default(),
            waiting: Mutex::default(),
            uid: OnceLock::new(),
        })))
    }
}

impl NodeRedis {
    /// Connects with the options that `createAdapter` has by default.
    pub async fn connect(client: redis::Client) -> Result<Self, Error> {
        Self::builder(client).connect().await
    }

    /// To choose the options.
    pub fn builder(client: redis::Client) -> Builder {
        Builder {
            client,
            key: "socket.io".into(),
            request_timeout: Duration::from_secs(5),
        }
    }

    /// Says what the other servers see as `socket.data` of the sockets here. It gets the namespace and the id, and
    /// must not wait. Without it they see an empty object.
    pub fn socket_data(&self, data: impl Fn(&str, Sid) -> Json + Send + Sync + 'static) {
        let slot = self.0.socket_data.write();
        *slot.unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(data));
    }

    /// The sockets of all the servers, this one included, that are in any of the rooms (in the namespace, without
    /// rooms). The namespace must exist here.
    ///
    /// A server that doesn't answer in time is left out.
    pub async fn sockets(
        &self,
        namespace: &str,
        rooms: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Vec<RemoteSocket>, Error> {
        let rooms = rooms.into_iter().map(|room| Room::Owned(room.into()));
        let request = Request {
            kind: kind::FETCH,
            opts: Some(To {
                rooms: rooms.collect(),
                ..To::default()
            }),
            ..Request::default()
        };
        let shared = &self.0;
        let channel = shared.request_channel(namespace);
        let servers = shared.servers(&channel).await?;
        let answers = shared.ask(&channel, request, servers, true).await?;
        Ok(answers.into_iter().flat_map(remote_sockets).collect())
    }
}

impl std::fmt::Debug for NodeRedis {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut all = f.debug_struct("NodeRedis");
        all.field("key", &self.0.key).finish_non_exhaustive()
    }
}

impl Shared {
    fn request_channel(&self, namespace: &str) -> String {
        format!("{}-request#{namespace}#", self.key)
    }

    fn uid(&self) -> String {
        self.uid.get().map(Uid::to_string).unwrap_or_default()
    }

    async fn publish(&self, channel: &str, message: Vec<u8>) -> Result<(), Error> {
        let mut redis = self.publisher.clone();
        match redis.publish::<_, _, ()>(channel, &message).await {
            // The first to use a connection that was lost finds out, and it opens again after that.
            Err(err) if err.is_connection_dropped() => {
                Ok(redis.publish::<_, _, ()>(channel, &message).await?)
            }
            done => Ok(done?),
        }
    }

    /// How many there are, with this one: all of them listen for requests.
    async fn servers(&self, request_channel: &str) -> Result<usize, Error> {
        let mut count = redis::cmd("PUBSUB");
        count.arg("NUMSUB").arg(request_channel);
        let mut redis = self.publisher.clone();
        let servers = match count.query_async::<(String, usize)>(&mut redis).await {
            Err(err) if err.is_connection_dropped() => count.query_async(&mut redis).await,
            done => done,
        };
        Ok(servers?.1)
    }

    fn wait_for(self: &Arc<Self>, id: &str, with_us: bool) -> Answers {
        let (answers, receiver) = mpsc::unbounded_channel();
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        waiting.insert(id.into(), Waiting { answers, with_us });
        Answers {
            receiver,
            id: id.into(),
            shared: self.clone(),
        }
    }

    /// What `servers` of them answer, or those that do in time.
    async fn ask(
        self: &Arc<Self>,
        channel: &str,
        mut request: Request,
        servers: usize,
        with_us: bool,
    ) -> Result<Vec<Response>, Error> {
        if servers == 0 {
            return Ok(vec![]);
        }
        let id = Uid::new().to_string();
        request.uid = Some(self.uid());
        request.request_id = Some(id.clone());
        let mut waiting = self.wait_for(&id, with_us);
        self.publish(channel, json(&request)?).await?;
        let until = Instant::now() + self.request_timeout;
        let mut answers = Vec::with_capacity(servers);
        while answers.len() < servers {
            match timeout_at(until, waiting.receiver.recv()).await {
                Ok(Some(answer)) => answers.push(answer),
                _ => {
                    let answered = answers.len();
                    tracing::warn!(channel, answered, servers, "some servers didn't answer");
                    break;
                }
            }
        }
        Ok(answers)
    }
}

fn remote_sockets(answer: Response) -> impl Iterator<Item = RemoteSocket> {
    let sockets = answer.sockets.into_iter().flatten();
    sockets.filter_map(|socket| {
        let socket = RemoteSocket::deserialize(socket);
        socket
            .inspect_err(|err| tracing::warn!(%err, "a socket of another server was left out"))
            .ok()
    })
}

fn json(message: &impl serde::Serialize) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(message).map_err(|err| Error::Encode(err.to_string()))
}

fn msgpack(message: &impl serde::Serialize) -> Result<Vec<u8>, Error> {
    rmp_serde::to_vec_named(message).map_err(|err| Error::Encode(err.to_string()))
}

/// Stops waiting when dropped.
struct Answers {
    receiver: mpsc::UnboundedReceiver<Response>,
    id: String,
    shared: Arc<Shared>,
}

impl Drop for Answers {
    fn drop(&mut self) {
        let waiting = self.shared.waiting.lock();
        waiting
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.id);
    }
}

/// One namespace of this server, sharing its rooms with the same one of the others.
pub struct NodeRedisAdapter<E> {
    shared: Arc<Shared>,
    local: CoreLocalAdapter<E>,
    /// `<key>#<namespace>#`, and then `<room>#` when it's for only one.
    broadcasts: String,
    requests: String,
    /// Some answer here, and others with our id at the end.
    responses: String,
    closed: watch::Sender<bool>,
}

impl<E> DefinedAdapter for NodeRedisAdapter<E> {}

impl<E: SocketEmitter> CoreAdapter<E> for NodeRedisAdapter<E> {
    type Error = Error;
    type State = NodeRedis;
    type AckStream = Pin<Box<dyn FusedStream<Item = AckStreamItem<E::AckError>> + Send>>;
    type InitRes = InitRes<Error>;

    fn new(state: &NodeRedis, local: CoreLocalAdapter<E>) -> Self {
        let shared = state.0.clone();
        let uid = shared.uid.get_or_init(|| local.server_id());
        // One `NodeRedis` for two servers: each would take what the other says as its own.
        assert_eq!(*uid, local.server_id(), "a NodeRedis is for one SocketIo");
        let (key, namespace) = (&shared.key, local.path());
        NodeRedisAdapter {
            broadcasts: format!("{key}#{namespace}#"),
            requests: shared.request_channel(namespace),
            responses: format!("{key}-response#{namespace}#"),
            closed: watch::Sender::new(false),
            shared,
            local,
        }
    }

    fn init(self: Arc<Self>, on_success: impl FnOnce() + Send + 'static) -> Self::InitRes {
        InitRes::new(Box::pin(async move {
            let messages = self.subscribe().await?;
            let closed = self.closed.subscribe();
            tokio::spawn(self.listen(messages, closed));
            on_success();
            Ok(())
        }))
    }

    async fn close(&self) -> Result<(), Error> {
        self.closed.send_replace(true);
        Ok(())
    }

    async fn server_count(&self) -> Result<u16, Error> {
        let servers = self.shared.servers(&self.requests).await?;
        Ok(servers.try_into().unwrap_or(u16::MAX))
    }

    async fn broadcast(
        &self,
        packet: Packet,
        opts: BroadcastOptions,
    ) -> Result<(), BroadcastError> {
        let message = match self.to_others(&opts) {
            Some(to) => Some((self.channel(&to), self.message(&packet, to)?)),
            None => None,
        };
        self.name_after_ids(&opts);
        let here = self.local.broadcast(packet, opts);
        if let Some((channel, message)) = message {
            let sent = self.shared.publish(&channel, message).await;
            sent.map_err(AdapterError::from)?;
        }
        Ok(here?)
    }

    async fn broadcast_with_ack(
        &self,
        packet: Packet,
        opts: BroadcastOptions,
        timeout: Option<Duration>,
    ) -> Result<Self::AckStream, Error> {
        self.name_after_ids(&opts);
        let Some(mut to) = self.to_others(&opts) else {
            let (acks, _) = self.local.broadcast_with_ack(packet, opts, timeout);
            return Ok(Box::pin(acks));
        };
        let servers = self.shared.servers(&self.requests).await?;
        let wait = timeout.unwrap_or(self.local.ack_timeout());
        to.flags.get_or_insert_default().timeout = Some(wait.as_secs_f64() * 1000.0);
        let id = Uid::new().to_string();
        let request = Request {
            kind: kind::BROADCAST,
            uid: Some(self.shared.uid()),
            request_id: Some(id.clone()),
            opts: Some(to),
            packet: Some(self.packet(&packet)?),
            ..Request::default()
        };
        let request = msgpack(&request)?;
        let answers = self.shared.wait_for(&id, false);
        self.shared.publish(&self.requests, request).await?;
        let (here, _) = self.local.broadcast_with_ack(packet, opts, timeout);

        let others = Remote {
            answers,
            servers: servers.saturating_sub(1),
            acks: 0,
            until: Instant::now() + wait,
        };
        // The servers of Node don't say who each one is from.
        let others = stream::unfold(others, |mut others| async {
            let ack = others.next().await?;
            Some(((Sid::ZERO, Ok(ack)), others))
        });
        Ok(Box::pin(stream::select(here, others)))
    }

    async fn add_sockets(
        &self,
        opts: BroadcastOptions,
        rooms: impl RoomParam,
    ) -> Result<(), Error> {
        let rooms: Vec<Room> = rooms.into_room_iter().collect();
        self.name_after_ids(&opts);
        let to = self.to_others(&opts);
        self.local.add_sockets(opts, rooms.clone());
        self.tell(kind::JOIN, to, Some(rooms), None).await
    }

    async fn del_sockets(
        &self,
        opts: BroadcastOptions,
        rooms: impl RoomParam,
    ) -> Result<(), Error> {
        let rooms: Vec<Room> = rooms.into_room_iter().collect();
        self.name_after_ids(&opts);
        let to = self.to_others(&opts);
        self.local.del_sockets(opts, rooms.clone());
        self.tell(kind::LEAVE, to, Some(rooms), None).await
    }

    async fn disconnect_socket(&self, opts: BroadcastOptions) -> Result<(), BroadcastError> {
        self.name_after_ids(&opts);
        let to = self.to_others(&opts);
        let here = self.local.disconnect_socket(opts);
        let told = self.tell(kind::DISCONNECT, to, None, Some(false)).await;
        told.map_err(AdapterError::from)?;
        Ok(here?)
    }

    async fn rooms(&self, opts: BroadcastOptions) -> Result<Vec<Room>, Error> {
        self.name_after_ids(&opts);
        let mut rooms: HashSet<Room> = self.local.rooms(opts.clone());
        if let Some(to) = self.to_others(&opts) {
            let is_all = to.rooms.is_empty() && to.except.is_empty();
            let request = Request {
                kind: if is_all { kind::ALL_ROOMS } else { kind::FETCH },
                opts: Some(to),
                ..Request::default()
            };
            for mut answer in self.ask(request).await? {
                rooms.extend(answer.rooms.take().into_iter().flatten());
                let sockets = remote_sockets(answer);
                rooms.extend(sockets.flat_map(|s| s.rooms).map(Room::Owned));
            }
        }
        Ok(rooms.into_iter().collect())
    }

    /// Without the ones of Node: their ids don't fit in a [`Sid`]. [`NodeRedis::sockets`] says them all.
    async fn fetch_sockets(&self, opts: BroadcastOptions) -> Result<Vec<RemoteSocketData>, Error> {
        self.name_after_ids(&opts);
        let mut sockets = self.local.fetch_sockets(opts.clone());
        if let Some(to) = self.to_others(&opts) {
            let request = Request {
                kind: kind::FETCH,
                opts: Some(to),
                ..Request::default()
            };
            for found in self.ask(request).await?.into_iter().flat_map(|a| a.sockets) {
                let ids = found.iter().filter_map(|socket| socket["id"].as_str());
                sockets.extend(
                    ids.filter_map(|id| id.parse().ok())
                        .map(|id| RemoteSocketData {
                            id,
                            // They don't say where it is: what is for it goes to all, and only the one that has it does it.
                            server_id: Uid::ZERO,
                            ns: self.local.path().clone(),
                        }),
                );
            }
        }
        Ok(sockets)
    }

    fn get_local(&self) -> &CoreLocalAdapter<E> {
        &self.local
    }
}

/// The acknowledgements of the clients of the other servers.
struct Remote {
    answers: Answers,
    /// The ones that haven't said yet how many clients they sent it to.
    servers: usize,
    /// How many are still to come of those that did. An early one may arrive before its count.
    acks: i64,
    until: Instant,
}

impl Remote {
    async fn next(&mut self) -> Option<Value> {
        while self.servers > 0 || self.acks > 0 {
            let answer = timeout_at(self.until, self.answers.receiver.recv());
            let answer = answer.await.ok()??;
            if let Some(clients) = answer.client_count {
                self.servers = self.servers.saturating_sub(1);
                self.acks += i64::from(clients);
            } else if answer.ack.is_some() {
                self.acks -= 1;
                return answer.ack;
            }
        }
        None
    }
}

impl<E: SocketEmitter> NodeRedisAdapter<E> {
    /// Who it's for, as Node says it. `None` when it's for nobody else.
    fn to_others(&self, opts: &BroadcastOptions) -> Option<To> {
        if opts.is_local(self.local.server_id()) {
            return None;
        }
        let mut to = To {
            rooms: opts.rooms.to_vec(),
            except: opts.except.to_vec(),
            flags: None,
        };
        let to_all = opts.has_flag(BroadcastFlags::Broadcast);
        match opts.sid {
            // Whoever sends it doesn't get it. In Node each socket is in a room with its id.
            Some(sender) if to_all => to.except.push(Room::Owned(sender.to_string())),
            Some(one) if to.rooms.is_empty() => to.rooms.push(Room::Owned(one.to_string())),
            None if to.rooms.is_empty() && !to_all => return None,
            _ => {}
        }
        if opts.has_flag(BroadcastFlags::Volatile) {
            to.flags.get_or_insert_default().volatile = Some(true);
        }
        Some(to)
    }

    /// The other way around.
    fn options_of(&self, to: To) -> BroadcastOptions {
        let mut opts = BroadcastOptions::default();
        if to.rooms.is_empty() {
            opts.add_flag(BroadcastFlags::Broadcast);
        }
        if to.flags.is_some_and(|flags| flags.volatile == Some(true)) {
            opts.add_flag(BroadcastFlags::Volatile);
        }
        opts.rooms = to.rooms.into();
        opts.except = to.except.into();
        self.name_after_ids(&opts);
        opts
    }

    /// In Node each socket is in a room with its own id, and that's how one is told apart from the rest. Here they
    /// aren't: the socket joins it when somebody uses it.
    fn name_after_ids(&self, opts: &BroadcastOptions) {
        for room in opts.rooms.iter().chain(&opts.except) {
            let Ok(id) = room.parse::<Sid>() else {
                continue;
            };
            let is_here = || {
                !self
                    .local
                    .fetch_sockets(BroadcastOptions::new(id))
                    .is_empty()
            };
            if !is_here() || self.local.socket_rooms(id).contains(room) {
                continue;
            }
            self.local.add_all(id, room.clone());
            // It left in the meantime: nobody would empty the room.
            if !is_here() {
                self.local.del_all(id);
            }
        }
    }

    /// What is for one room goes in a channel of its own, so that the servers without it don't even read it.
    fn channel(&self, to: &To) -> String {
        match &to.rooms[..] {
            [room] => format!("{}{room}#", self.broadcasts),
            _ => self.broadcasts.clone(),
        }
    }

    fn packet(&self, packet: &Packet) -> Result<wire::Packet, Error> {
        let data = match &packet.inner {
            PacketData::Event(data, _) | PacketData::BinaryEvent(data, _) => data,
            _ => return Err(Error::Encode("only events are for many".into())),
        };
        Ok(wire::Packet {
            kind: EVENT,
            data: value::to_node(data).map_err(Error::Encode)?,
            nsp: Some(packet.ns.to_string()),
        })
    }

    fn message(&self, packet: &Packet, to: To) -> Result<Vec<u8>, AdapterError> {
        let packet = self.packet(packet)?;
        Ok(msgpack(&(self.shared.uid(), packet, to))?)
    }

    async fn ask(&self, request: Request) -> Result<Vec<Response>, Error> {
        let servers = self.shared.servers(&self.requests).await?;
        let others = servers.saturating_sub(1);
        self.shared
            .ask(&self.requests, request, others, false)
            .await
    }

    /// Nobody answers these.
    async fn tell(
        &self,
        kind: u8,
        to: Option<To>,
        rooms: Option<Vec<Room>>,
        close: Option<bool>,
    ) -> Result<(), Error> {
        if to.is_none() {
            return Ok(());
        }
        let request = Request {
            kind,
            uid: Some(self.shared.uid()),
            opts: to,
            rooms,
            close,
            ..Request::default()
        };
        self.shared.publish(&self.requests, json(&request)?).await
    }

    async fn subscribe(&self) -> Result<PubSub, Error> {
        let mut messages = self.shared.client.get_async_pubsub().await?;
        messages.psubscribe(format!("{}*", self.broadcasts)).await?;
        let ours = format!("{}{}#", self.responses, self.shared.uid());
        let channels = [&self.requests, &self.responses, &ours];
        messages.subscribe(&channels[..]).await?;
        Ok(messages)
    }

    /// Takes what the others say until the namespace closes. If Redis goes away, it waits for it to come back.
    async fn listen(self: Arc<Self>, mut messages: PubSub, mut closed: watch::Receiver<bool>) {
        let work = async {
            loop {
                let mut stream = messages.on_message();
                while let Some(message) = stream.next().await {
                    self.receive(message.get_channel_name(), message.get_payload_bytes());
                }
                drop(stream);
                tracing::warn!("the connection to Redis was lost");
                let mut wait = FIRST_RETRY;
                messages = loop {
                    match self.subscribe().await {
                        Ok(again) => break again,
                        Err(err) => tracing::warn!(%err, "can't connect to Redis"),
                    }
                    sleep(wait).await;
                    wait = (wait * 2).min(LAST_RETRY);
                };
                tracing::info!("connected to Redis again");
            }
        };
        tokio::select! {
            () = work => {}
            _ = closed.wait_for(|closed| *closed) => {}
        }
    }

    fn receive(self: &Arc<Self>, channel: &str, message: &[u8]) {
        let done = if let Some(room) = channel.strip_prefix(&self.broadcasts) {
            self.received_broadcast(room, message)
        } else if channel == self.requests {
            self.received_request(message)
        } else {
            self.received_response(message)
        };
        if let Err(err) = done {
            tracing::warn!(channel, err, "a message of another server was left out");
        }
    }

    fn received_broadcast(&self, room: &str, message: &[u8]) -> Result<(), String> {
        if let Some(room) = room.strip_suffix('#') {
            let mut opts = BroadcastOptions::default();
            opts.rooms.push(Room::Owned(room.into()));
            self.name_after_ids(&opts);
            if self.local.sockets(opts).is_empty() {
                return Ok(());
            }
        }
        let (from, packet, to): Broadcast = wire::read(message)?;
        let is_ours = from.as_str() == Some(&self.shared.uid());
        let Some(packet) = packet.filter(|_| !is_ours) else {
            return Ok(());
        };
        if packet.nsp.as_deref().unwrap_or("/") != &**self.local.path() {
            return Ok(());
        }
        let packet = self.event(packet)?;
        if let Err(errors) = self.local.broadcast(packet, self.options_of(to)) {
            not_sent(&errors);
        }
        Ok(())
    }

    fn event(&self, packet: wire::Packet) -> Result<Packet, String> {
        let data = value::from_node(self.local.parser(), packet.data)?;
        Ok(Packet::event(self.local.path().clone(), data))
    }

    fn received_request(self: &Arc<Self>, message: &[u8]) -> Result<(), String> {
        let request: Request = wire::read(message)?;
        let id = request.request_id.unwrap_or_default();
        if request.uid == Some(self.shared.uid()) {
            let waiting = self.shared.waiting.lock();
            let waiting = waiting.unwrap_or_else(PoisonError::into_inner);
            if !waiting.get(&id).is_some_and(|waiting| waiting.with_us) {
                return Ok(());
            }
        }
        let rooms = request.rooms.unwrap_or_default();
        let to = request.opts;
        let mut answer = Response {
            request_id: Some(id),
            ..Response::default()
        };
        match (request.kind, to) {
            (kind::SOCKETS, _) => {
                let to = To {
                    rooms,
                    ..To::default()
                };
                let ids = self.local.sockets(self.options_of(to));
                let ids = ids.into_iter().map(|id| id.to_string().into());
                answer.sockets = Some(ids.collect());
            }
            (kind::ALL_ROOMS, _) => {
                let mut all = BroadcastOptions::default();
                all.add_flag(BroadcastFlags::Broadcast);
                answer.rooms = Some(self.local.rooms(all).into_iter().collect());
            }
            (kind::FETCH, Some(to)) => {
                let sockets = self.local.fetch_sockets(self.options_of(to));
                answer.sockets = Some(sockets.iter().map(|s| self.describe(s.id)).collect());
            }
            (kind::JOIN, Some(to)) => {
                self.local.add_sockets(self.options_of(to), rooms);
                return Ok(());
            }
            (kind::LEAVE, Some(to)) => {
                self.local.del_sockets(self.options_of(to), rooms);
                return Ok(());
            }
            (kind::DISCONNECT, Some(to)) => {
                if let Err(errors) = self.local.disconnect_socket(self.options_of(to)) {
                    not_sent(&errors);
                }
                return Ok(());
            }
            (kind::BROADCAST, Some(to)) => {
                let packet = request.packet.ok_or("a broadcast without packet")?;
                return self.send_and_answer(packet, to, answer);
            }
            // `serverSideEmit`: `socketioxide` has nobody to give it to.
            (kind::SERVER_SIDE_EMIT, _) => return Ok(()),
            (other, _) => return Err(format!("unknown request {other}")),
        }
        let answer = json(&answer).map_err(|err| err.to_string())?;
        self.reply(answer);
        Ok(())
    }

    /// First says how many clients get it, and then what each one answers.
    fn send_and_answer(
        self: &Arc<Self>,
        packet: wire::Packet,
        to: To,
        answer: Response,
    ) -> Result<(), String> {
        let packet = self.event(packet)?;
        let wait = to.flags.as_ref().and_then(|flags| flags.timeout);
        let wait = wait.and_then(|ms| Duration::try_from_secs_f64(ms / 1000.0).ok());
        let opts = self.options_of(to);
        let (acks, clients) = self.local.broadcast_with_ack(packet, opts, wait);
        let count = Response {
            kind: Some(kind::CLIENT_COUNT),
            request_id: answer.request_id.clone(),
            client_count: Some(clients),
            ..Response::default()
        };
        let this = self.clone();
        tokio::spawn(async move {
            let mut answer = Response {
                kind: Some(kind::ACK),
                ..answer
            };
            this.send(json(&count)).await;
            let mut acks = Box::pin(acks);
            while let Some((_, ack)) = acks.next().await {
                // One that doesn't answer in time isn't said.
                let Ok(ack) = ack else { continue };
                let arguments = value::to_node(&ack).ok();
                let first = arguments.as_ref().and_then(|all| all.as_array()?.first());
                answer.packet = Some(first.cloned().unwrap_or(rmpv::Value::Nil));
                this.send(msgpack(&answer)).await;
            }
        });
        Ok(())
    }

    fn describe(&self, id: Sid) -> Json {
        let data = self.shared.socket_data.read();
        let data = data.unwrap_or_else(PoisonError::into_inner).clone();
        let own = Room::Owned(id.to_string());
        let mut rooms: Vec<Room> = self.local.socket_rooms(id).into_iter().collect();
        rooms.retain(|room| *room != own);
        rooms.insert(0, own);
        json!({
            "id": id,
            "rooms": rooms,
            "data": data.map_or_else(|| json!({}), |data| data(self.local.path(), id)),
            "handshake": { "headers": {}, "query": {}, "auth": {} },
        })
    }

    fn reply(self: &Arc<Self>, answer: Vec<u8>) {
        let this = self.clone();
        tokio::spawn(async move { this.send(Ok(answer)).await });
    }

    async fn send(&self, answer: Result<Vec<u8>, Error>) {
        let sent = match answer {
            Ok(answer) => self.shared.publish(&self.responses, answer).await,
            Err(err) => Err(err),
        };
        if let Err(err) = sent {
            tracing::warn!(%err, "an answer for another server wasn't sent");
        }
    }

    fn received_response(&self, message: &[u8]) -> Result<(), String> {
        let mut answer: Response = wire::read(message)?;
        let waiting = self.shared.waiting.lock();
        let waiting = waiting.unwrap_or_else(PoisonError::into_inner);
        let id = answer.request_id.as_deref().unwrap_or_default();
        let Some(waiting) = waiting.get(id) else {
            // Of what another server asked.
            return Ok(());
        };
        if answer.kind == Some(kind::ACK) {
            let packet = answer.packet.take().unwrap_or(rmpv::Value::Nil);
            answer.ack = Some(value::ack_from_node(self.local.parser(), packet)?);
        }
        // Nobody to take it: it stopped waiting right now.
        let _ = waiting.answers.send(answer);
        Ok(())
    }
}

fn not_sent(errors: &[SocketError]) {
    let sockets = errors.len();
    tracing::debug!(sockets, "some sockets didn't get what another server sent");
}
