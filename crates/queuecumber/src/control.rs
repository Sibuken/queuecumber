use crate::postgres::Db;
use serde_json::json;
use std::{
    collections::BTreeMap,
    io::{Error, Result},
};

pub async fn command(args: &[String]) -> Result<()> {
    let op = match (args[0].as_str(), args[1].as_str()) {
        ("deployment", "activate") => "activate",
        ("worker", "drain") => "drain",
        _ => return Err(Error::other("invalid command")),
    };
    let mut opts = BTreeMap::new();
    for pair in args[2..].chunks(2) {
        if pair.len() != 2 || opts.insert(pair[0].as_str(), pair[1].as_str()).is_some() {
            return Err(Error::other("invalid arguments"));
        }
    }
    let mut take = |key| {
        opts.remove(key)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::other(format!("missing {key}")))
    };
    let generation = take("--generation")?.parse::<i64>().map_err(Error::other)?;
    let request = if op == "activate" {
        json!({"generation":generation,"key":take("--key")?,"group":take("--group")?,"build":take("--build")?})
    } else {
        json!({"generation":generation,"session":take("--session")?})
    };
    if !opts.is_empty() || generation < 1 {
        return Err(Error::other("invalid arguments"));
    }
    let reply = Db::new().await?.control(op, &request).await?;
    println!("{reply}");
    Ok(())
}
