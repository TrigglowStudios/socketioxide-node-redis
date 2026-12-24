//! The messages of `@socket.io/redis-adapter`, as its `dist/index.js` writes and reads them.
use crate::value;
use rmpv::Value as Any;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value as Json;
use socketioxide_core::adapter::Room;
use std::borrow::Cow;

/// `type` of a request, and of some of the answers.
pub mod kind {
    pub const SOCKETS: u8 = 0;
    pub const ALL_ROOMS: u8 = 1;
    pub const JOIN: u8 = 2;
    pub const LEAVE: u8 = 3;
    pub const DISCONNECT: u8 = 4;
    pub const FETCH: u8 = 5;
    pub const SERVER_SIDE_EMIT: u8 = 6;
    pub const BROADCAST: u8 = 7;
    pub const CLIENT_COUNT: u8 = 8;
    pub const ACK: u8 = 9;
}

/// `PacketType.EVENT` of `socket.io-parser`. A packet with binary data also has this one: the parser of each server
/// finds out by itself.
pub const EVENT: u8 = 2;

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Flags {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volatile: Option<bool>,
    /// Milliseconds to wait for the acknowledgements.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
}

/// Who a message is for.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct To {
    #[serde(default, deserialize_with = "rooms")]
    pub rooms: Vec<Room>,
    #[serde(default, deserialize_with = "rooms")]
    pub except: Vec<Room>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flags: Option<Flags>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Packet {
    #[serde(rename = "type")]
    pub kind: u8,
    /// The name of the event and its arguments.
    pub data: Any,
    /// Node takes one without it as of the main namespace.
    #[serde(default)]
    pub nsp: Option<String>,
}

/// In the broadcast channel: who sends it, what and to whom.
pub type Broadcast = (Any, Option<Packet>, To);

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Request {
    #[serde(rename = "type")]
    pub kind: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opts: Option<To>,
    /// Those to join or leave, or to look for.
    #[serde(
        default,
        deserialize_with = "maybe_rooms",
        skip_serializing_if = "Option::is_none"
    )]
    pub rooms: Option<Vec<Room>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub packet: Option<Packet>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Response {
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<u8>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sockets: Option<Vec<Json>>,
    #[serde(
        default,
        deserialize_with = "maybe_rooms",
        skip_serializing_if = "Option::is_none"
    )]
    pub rooms: Option<Vec<Room>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_count: Option<u32>,
    /// What a client acknowledged with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub packet: Option<Any>,
    /// The same, for a client of here.
    #[serde(skip)]
    pub ack: Option<socketioxide_core::Value>,
}

/// JSON or MessagePack: the Node adapter uses each for some messages, and tells them apart the same way.
pub fn read<'a, T: Deserialize<'a>>(message: &'a [u8]) -> Result<T, String> {
    match message.first() {
        Some(b'{') => serde_json::from_slice(message).map_err(|err| err.to_string()),
        _ => rmp_serde::from_slice(message).map_err(|err| err.to_string()),
    }
}

/// A room is anything in JavaScript. Its text is its name here.
#[derive(Deserialize)]
struct Name(Any);

impl From<Name> for Room {
    fn from(name: Name) -> Self {
        Cow::Owned(value::text(&name.0))
    }
}

fn rooms<'a, D: Deserializer<'a>>(from: D) -> Result<Vec<Room>, D::Error> {
    Ok(maybe_rooms(from)?.unwrap_or_default())
}

/// The rooms of a socket of another server.
pub fn names<'a, D: Deserializer<'a>>(from: D) -> Result<Vec<String>, D::Error> {
    Ok(rooms(from)?.into_iter().map(Cow::into_owned).collect())
}

fn maybe_rooms<'a, D: Deserializer<'a>>(from: D) -> Result<Option<Vec<Room>>, D::Error> {
    let names = Option::<Vec<Name>>::deserialize(from)?;
    Ok(names.map(|names| names.into_iter().map(Room::from).collect()))
}
