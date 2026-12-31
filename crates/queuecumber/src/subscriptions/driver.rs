use super::{Error, Result, Value};
#[cfg(feature = "source-amqp")]
static OPTIONS: std::sync::LazyLock<jsonschema::Validator> = std::sync::LazyLock::new(|| {
    super::compile::schema(include_str!("../../contracts/rabbitmq-options.schema.json"))
});

pub(super) fn validate(source: &Value) -> Result<()> {
    #[cfg(feature = "source-amqp")]
    if source["driver_id"] == "rabbitmq" {
        if source["settings_version"].as_i64() != Some(1) {
            return Err(Error::new("UnsupportedVersion", "source.settings_version"));
        }
        let options = &source["options"];
        if !OPTIONS.is_valid(options)
            || !options["prefetch"].is_u64()
            || !options["queue"]
                .as_str()
                .is_some_and(|q| q.len() <= 255 && !q.contains('\0'))
        {
            return Err(Error::new("InvalidOptions", "source.options"));
        }
        if source["codec"] != "json" {
            return Err(Error::new("UnsupportedCodec", "source.codec"));
        }
        return Ok(());
    }
    let _ = source;
    Err(Error::new("UnsupportedDriver", "source.driver_id"))
}
