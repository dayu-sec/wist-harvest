//! 时间格式约定。
//!
//! - `snap_id` 的时间部分固定为 UTC `yyyyMMddTHHmmssZ`；
//! - 运行报告里的时间用 UTC RFC3339（毫秒）；
//! - 帧体里的 `collected_at` 沿用交接文档样例的 `+08:00` 形态。

use chrono::{DateTime, FixedOffset, NaiveDateTime, SecondsFormat, TimeZone, Utc};

use crate::model::Presence;

/// snap_id 的时间后缀，例如 `20261112T100000Z`。
pub fn snap_timestamp(at: DateTime<Utc>) -> String {
    at.format("%Y%m%dT%H%M%SZ").to_string()
}

/// 报告/清单里的时间：UTC RFC3339，毫秒精度。
pub fn rfc3339_utc(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// 帧体 `collected_at`：固定 +08:00 的 RFC3339。
pub fn rfc3339_cn(at: DateTime<Utc>) -> String {
    let offset = FixedOffset::east_opt(8 * 3600).expect("+08:00 是合法偏移");
    at.with_timezone(&offset)
        .to_rfc3339_opts(SecondsFormat::Secs, false)
}

pub fn utc_now() -> DateTime<Utc> {
    Utc::now()
}

/// 云侧创建时间统一成 RFC3339 UTC（§4.3）。
///
/// 云响应可能给 RFC3339，也可能给 `YYYY-MM-DD HH:MM:SS` / `YYYY-MM-DDTHH:MM:SS`
/// （无时区，按 UTC 处理）。解析失败返回 `Absent` 并告警，不编造 1970 等占位值。
pub fn cloud_time_presence(raw: Option<&str>, context: &str) -> Presence<String> {
    let Some(raw) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Presence::Absent;
    };
    if let Ok(parsed) = DateTime::parse_from_rfc3339(raw) {
        return Presence::Present(
            parsed
                .with_timezone(&Utc)
                .to_rfc3339_opts(SecondsFormat::Secs, true),
        );
    }
    for format in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(raw, format) {
            return Presence::Present(
                Utc.from_utc_datetime(&naive)
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            );
        }
    }
    crate::redact::warn(format!("{context} 的创建时间无法解析，保持缺席: {raw}"));
    Presence::Absent
}

/// 把 `None` / 空串统一成 `Absent`，非空值保留 `Present`。
pub fn presence_non_empty(value: Option<&str>) -> Presence<String> {
    match value.map(str::trim) {
        Some(value) if !value.is_empty() => Presence::Present(value.to_string()),
        _ => Presence::Absent,
    }
}

/// 从 UNIX 时间戳重建 UTC 时间（TC3 签名测试与报告解析用）。
pub fn from_unix(seconds: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(seconds, 0)
        .single()
        .unwrap_or_else(Utc::now)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snap_timestamp_is_compact_utc() {
        let at = from_unix(1_760_000_000);
        assert_eq!(snap_timestamp(at), "20251009T085320Z");
    }

    #[test]
    fn collected_at_uses_plus_eight() {
        let at = from_unix(1_760_000_000);
        assert_eq!(rfc3339_cn(at), "2025-10-09T16:53:20+08:00");
    }

    #[test]
    fn cloud_time_normalizes_offsets_and_naive_timestamps() {
        assert_eq!(
            cloud_time_presence(Some("2026-10-01T18:00:00+08:00"), "test"),
            Presence::Present("2026-10-01T10:00:00Z".into())
        );
        assert_eq!(
            cloud_time_presence(Some("2026-10-01 10:00:00"), "test"),
            Presence::Present("2026-10-01T10:00:00Z".into())
        );
        assert_eq!(
            cloud_time_presence(Some("not-a-time"), "test"),
            Presence::Absent
        );
        assert_eq!(cloud_time_presence(None, "test"), Presence::Absent);
    }
}
