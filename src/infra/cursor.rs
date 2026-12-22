use std::{fmt::Display, str::FromStr};

use chrono::{DateTime, Utc};

use crate::error::{AppError, AppResult};

pub fn encode_cursor<T: Display>(created_at: DateTime<Utc>, id: T) -> String {
    hex::encode(format!("{}|{}", created_at.to_rfc3339(), id))
}

pub fn decode_cursor<T: FromStr>(raw: &str) -> AppResult<(DateTime<Utc>, T)> {
    let invalid = || AppError::BadRequest("Invalid cursor format".into());
    let bytes = hex::decode(raw).map_err(|_| invalid())?;
    let text = String::from_utf8(bytes).map_err(|_| invalid())?;
    let (ts_str, id_str) = text.split_once('|').ok_or_else(invalid)?;
    let ts = DateTime::parse_from_rfc3339(ts_str)
        .map_err(|_| invalid())?
        .with_timezone(&Utc);
    let id = id_str.parse::<T>().map_err(|_| invalid())?;
    Ok((ts, id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn cursor_roundtrip_works_for_uuid_and_i64() {
        let now = Utc::now();
        let uuid = Uuid::new_v4();
        let encoded_uuid = encode_cursor(now, uuid);
        let (ts, decoded_uuid) = decode_cursor::<Uuid>(&encoded_uuid).unwrap();
        assert_eq!(ts, now);
        assert_eq!(decoded_uuid, uuid);

        let encoded_i64 = encode_cursor(now, 42i64);
        let (ts2, decoded_i64) = decode_cursor::<i64>(&encoded_i64).unwrap();
        assert_eq!(ts2, now);
        assert_eq!(decoded_i64, 42i64);
    }

    #[test]
    fn cursor_rejects_malformed_input() {
        assert!(matches!(
            decode_cursor::<Uuid>("not-hex"),
            Err(AppError::BadRequest(_))
        ));
        assert!(matches!(
            decode_cursor::<i64>(&hex::encode("2026-12-22T00:00:00Z|abc")),
            Err(AppError::BadRequest(_))
        ));
    }
}
