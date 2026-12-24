//! What an event carries: plain values between servers (binary data included), and what the parser of `socketioxide`
//! writes for its clients.
use rmpv::Value as Any;
use serde::ser::{Serialize, SerializeTuple, Serializer};
use socketioxide_core::{Value, parser::Parse};

/// The event and its arguments, as the clients get them.
pub fn from_node(parser: impl Parse, data: Any) -> Result<Value, String> {
    let Any::Array(mut data) = data else {
        return Err("an event without data".into());
    };
    if data.is_empty() {
        return Err("an event without name".into());
    }
    let event = text(&data.remove(0));
    data.iter_mut().for_each(plain);
    let value = parser.encode_value(&Arguments(data), Some(&event));
    value.map_err(|err| err.to_string())
}

/// What a client acknowledged with, as `socketioxide` gets it from its own clients.
pub fn ack_from_node(parser: impl Parse, mut answer: Any) -> Result<Value, String> {
    plain(&mut answer);
    let value = parser.encode_value(&Arguments(vec![answer]), None);
    value.map_err(|err| err.to_string())
}

/// The list that a packet of `socketioxide` has inside.
pub fn to_node(value: &Value) -> Result<Any, String> {
    match value {
        Value::Str(text, parts) => {
            let mut data: Any = serde_json::from_str(text).map_err(|err| err.to_string())?;
            if let Some(parts) = parts {
                put_back(&mut data, &|at| parts.get(at).map(|part| part.to_vec()));
            }
            Ok(data)
        }
        Value::Bytes(bytes) => rmp_serde::from_slice(bytes).map_err(|err| err.to_string()),
    }
}

/// Binary data goes apart in the default parser, with `{"_placeholder":true,"num":0}` where it was.
fn put_back(value: &mut Any, part: &impl Fn(usize) -> Option<Vec<u8>>) {
    match value {
        Any::Array(all) => all.iter_mut().for_each(|value| put_back(value, part)),
        Any::Map(all) => {
            let get = |key: &str| all.iter().find(|(k, _)| k.as_str() == Some(key));
            let is_place = get("_placeholder").is_some_and(|(_, is)| is.as_bool() == Some(true));
            let at = get("num").and_then(|(_, at)| at.as_u64());
            match at.filter(|_| is_place).and_then(|at| part(at as usize)) {
                Some(bytes) => *value = Any::Binary(bytes),
                None => all.iter_mut().for_each(|(_, value)| put_back(value, part)),
            }
        }
        _ => {}
    }
}

/// Dates are the only thing of MessagePack that JSON doesn't have. `JSON.stringify` writes them as text.
fn plain(value: &mut Any) {
    match value {
        Any::Array(all) => all.iter_mut().for_each(plain),
        Any::Map(all) => all.iter_mut().for_each(|(_, value)| plain(value)),
        Any::Ext(kind, bytes) => *value = date(*kind, bytes).map_or(Any::Nil, Any::from),
        _ => {}
    }
}

/// The three timestamps of the MessagePack specification, as `Date.prototype.toISOString()` writes them.
fn date(kind: i8, bytes: &[u8]) -> Option<String> {
    let (seconds, nanos) = match (kind, bytes.len()) {
        (-1, 4) => (u32::from_be_bytes(bytes.try_into().ok()?).into(), 0),
        (-1, 8) => {
            let both = u64::from_be_bytes(bytes.try_into().ok()?);
            ((both & 0x3_ffff_ffff) as i64, (both >> 34) as u32)
        }
        (-1, 12) => {
            let nanos = u32::from_be_bytes(bytes[..4].try_into().ok()?);
            (i64::from_be_bytes(bytes[4..].try_into().ok()?), nanos)
        }
        _ => return None,
    };
    // Days to a date: https://howardhinnant.github.io/date_algorithms.html#civil_from_days
    let days = seconds.div_euclid(86_400).checked_add(719_468)?;
    let era = days.div_euclid(146_097);
    let of_era = days.rem_euclid(146_097);
    let year = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year + year / 4 - year / 100);
    let shifted = (5 * of_year + 2) / 153;
    let day = of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 {
        shifted + 3
    } else {
        shifted - 9
    };
    let year = year + era * 400 + i64::from(month <= 2);
    let year = match year {
        0..=9999 => format!("{year:04}"),
        -271_821..=275_760 => format!("{year:+07}"),
        _ => return None,
    };
    let time = seconds.rem_euclid(86_400);
    let (hour, minute, second) = (time / 3600, time / 60 % 60, time % 60);
    let milli = nanos / 1_000_000;
    Some(format!(
        "{year}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{milli:03}Z"
    ))
}

/// `String(value)`, for the names of events and rooms.
pub fn text(value: &Any) -> String {
    match value {
        Any::String(text) => String::from_utf8_lossy(text.as_bytes()).into_owned(),
        other => other.to_string(),
    }
}

/// Each one is an argument of the event: `socketioxide` does that with tuples.
struct Arguments(Vec<Any>);

impl Serialize for Arguments {
    fn serialize<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        let mut tuple = to.serialize_tuple(self.0.len())?;
        for argument in &self.0 {
            tuple.serialize_element(argument)?;
        }
        tuple.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_dates_as_javascript_does() {
        let of = |seconds: i64, nanos: u32| {
            let mut bytes = nanos.to_be_bytes().to_vec();
            bytes.extend(seconds.to_be_bytes());
            date(-1, &bytes).unwrap()
        };
        // From `new Date(...).toISOString()` in Node.
        assert_eq!(of(0, 0), "1970-01-01T00:00:00.000Z");
        assert_eq!(of(951_782_400, 5_000_000), "2000-02-29T00:00:00.005Z");
        assert_eq!(of(-1, 999_000_000), "1969-12-31T23:59:59.999Z");
        assert_eq!(of(253_402_300_800, 0), "+010000-01-01T00:00:00.000Z");
        assert_eq!(of(-62_198_755_200, 0), "-000001-01-01T00:00:00.000Z");
        let short = 1_767_225_599u32.to_be_bytes();
        assert_eq!(date(-1, &short).unwrap(), "2025-12-31T23:59:59.000Z");
        let both: u64 = (250_000_000 << 34) | 1_767_225_599;
        let both = date(-1, &both.to_be_bytes()).unwrap();
        assert_eq!(both, "2025-12-31T23:59:59.250Z");
        assert_eq!(date(5, &[1]), None);
        let mut far = vec![0; 4];
        far.extend(i64::MAX.to_be_bytes());
        assert_eq!(date(-1, &far), None);
    }

    #[test]
    fn puts_binary_data_back() {
        let parts = [bytes::Bytes::from_static(b"one"), "two".into()];
        let json = r#"["e",{"b":{"_placeholder":true,"num":1},"a":[{"num":0,"_placeholder":true}]},{"_placeholder":true,"num":7}]"#;
        let value = Value::Str(json.into(), Some(parts.into_iter().collect()));
        let data = to_node(&value).unwrap();
        assert_eq!(data[1]["b"], Any::Binary(b"two".to_vec()));
        assert_eq!(data[1]["a"][0], Any::Binary(b"one".to_vec()));
        assert_eq!(data[2]["num"], Any::from(7));
        // The keys keep their order.
        assert_eq!(data[1].as_map().unwrap()[0].0, Any::from("b"));
        // Something that a user wrote stays as it is.
        let data = to_node(&Value::Str(json.into(), None)).unwrap();
        assert_eq!(data[1]["b"]["num"], Any::from(1));
    }
}
