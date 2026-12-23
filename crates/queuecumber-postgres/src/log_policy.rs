use std::{
    env,
    io::{Error, Result},
};
use tokio_postgres::Transaction;

fn quantity(raw: &str, units: &[(&str, i64)]) -> Option<i64> {
    let (value, factor) = units
        .iter()
        .find_map(|(suffix, factor)| raw.strip_suffix(suffix).map(|v| (v, *factor)))
        .unwrap_or((raw, 1));
    value
        .parse::<i64>()
        .ok()?
        .checked_mul(factor)
        .filter(|n| *n >= 0)
}

fn setting(name: &str, units: &[(&str, i64)]) -> Result<Option<i64>> {
    env::var_os(name)
        .map(|raw| {
            raw.to_str()
                .and_then(|v| quantity(v, units))
                .ok_or_else(|| Error::other(format!("invalid {name}")))
        })
        .transpose()
}

// Deployment-wide policy is owned by the migration connection. Absent settings
// preserve the values already installed, including an explicit opt-out.
pub(super) async fn configure(tx: &Transaction<'_>) -> Result<()> {
    let size = setting(
        "QUEUECUMBER_LOG_MAX_SIZE",
        &[("KiB", 1024), ("MiB", 1 << 20), ("GiB", 1 << 30), ("B", 1)],
    )?;
    let ttl = setting(
        "QUEUECUMBER_LOG_RETENTION",
        &[("s", 1), ("m", 60), ("h", 3600), ("d", 86400)],
    )?;
    let high = setting("QUEUECUMBER_LOG_EVICTION_HIGH", &[])?;
    let low = setting("QUEUECUMBER_LOG_EVICTION_LOW", &[])?;
    if [size, ttl, high, low].iter().all(Option::is_none) {
        return Ok(());
    }
    tx.execute(
        "update retention set log_max_bytes=coalesce($1::bigint,log_max_bytes),
                logs=coalesce($2::bigint*interval '1 second',logs),
                log_high=coalesce($3::bigint,log_high), log_low=coalesce($4::bigint,log_low)",
        &[&size, &ttl, &high, &low],
    )
    .await
    .map_err(|e| {
        Error::other(format!(
            "invalid log policy (require positive TTL and 0 <= low < high <= 100): {e}"
        ))
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn log_policy_rejects_bad_units_and_overflow() {
        let units = &[("GiB", 1 << 30), ("B", 1)];
        assert_eq!(quantity("1GiB", units), Some(1 << 30));
        assert_eq!(quantity("0", units), Some(0));
        for v in ["-1", "1GB", "", "99999999999999GiB"] {
            assert_eq!(quantity(v, units), None);
        }
    }
}
