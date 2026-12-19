use crate::postgres::{Db, listen};
use crate::{executor::Executor, wire::check};
use serde_json::{Value, json};
use std::{
    env,
    io::{Error, Result},
    time::Duration,
};
use tokio::{
    process::Command,
    signal::unix::{SignalKind, signal},
    sync::{mpsc, watch},
    time::{sleep, timeout},
};

fn storage(mode: &str) -> Command {
    let mut cmd = Command::new("python");
    cmd.args(["-m", "queuecumber.storage", mode])
        .kill_on_drop(true);
    cmd
}
pub async fn migrate() -> Result<()> {
    check(storage("migrate").status().await?.success())
}
type Slot = (&'static str, Executor);
async fn execute(mut slot: Slot, j: Value, tx: mpsc::Sender<Result<Slot>>) -> Result<()> {
    let mut db = Db::new().await?;
    let token = &j["token"];
    let owner = json!({"session":j["session"],"token":token});
    if slot.0 == "async_io" && fault("before-send") {
        std::fs::remove_file("/tmp/before-send")?;
        let msg =
            json!({"session":j["session"],"token":token,"base":j["base"],"out":{"not_sent":true}});
        check(db.call("finish", &msg).await?["status"] == "COMMITTED")?;
        println!("not sent {token}");
        return tx
            .send(Ok(slot))
            .await
            .map_err(|_| Error::other("slot closed"));
    }
    let out = {
        let run = slot.1.run(&j);
        tokio::pin!(run);
        loop {
            tokio::select! {
            result=&mut run=>break result?,
            ()=sleep(Duration::from_secs(5))=>{
            check(db.call("renew",&owner).await?==true)?;
            }
            }
        }
    };
    let msg = json!({"session":j["session"],"token":token,"base":j["base"],"out":out});
    let mut answer = db.call("finish", &msg).await?;
    if token["step_id"] == "s1" && fault("lose-commit") {
        // Discard the first connection before delivering the acknowledgement.
        drop(db);
        db = Db::new().await?;
        answer = db.call("finish", &msg).await?;
        check(answer["status"] == "DUPLICATE")?;
    }
    println!("ack {} {}", token, answer);
    slot.1.ack(&j, &answer).await?;
    tx.send(Ok(slot))
        .await
        .map_err(|_| Error::other("slot closed"))
}
pub fn fault(name: &str) -> bool {
    env::var_os("QC_TEST").is_some() && std::path::Path::new("/tmp").join(name).exists()
}
pub async fn worker() -> Result<()> {
    let mut db = Db::new().await?;
    let init = db.init().await?;
    let session = &init["session"];
    let mut free = Vec::new();
    for pool in ["workflow", "async_io"] {
        free.push((
            pool,
            timeout(Duration::from_secs(15), Executor::start(pool, &init)).await??,
        ));
    }
    let (wake, mut notifications) = watch::channel(false);
    let mut listener = tokio::spawn(listen(wake));
    timeout(Duration::from_secs(15), notifications.changed())
        .await?
        .map_err(Error::other)?;
    db.call("register",&json!({"node":env::var("NODE").unwrap_or_default(),"session":session,"build":"001","active":env::var_os("STANDBY").is_none()})).await?;
    println!("ready {session}");
    let (tx, mut rx) = mpsc::channel::<Result<Slot>>(2);
    let mut shutdown = signal(SignalKind::terminate())?;
    let mut pulse = tokio::time::interval(Duration::from_secs(5));
    loop {
        db.call("tick", &Value::Null).await?;
        for i in (0..free.len()).rev() {
            let job = db
                .call("claim", &json!({"session":session,"pool":free[i].0}))
                .await?;
            if job.is_null() {
                continue;
            }
            let slot = free.swap_remove(i);
            println!("dispatch {} {}", session, job["token"]);
            let sender = tx.clone();
            tokio::spawn(async move {
                if let Err(e) = execute(slot, job, sender.clone()).await {
                    let _ = sender.send(Err(e)).await;
                }
            });
        }
        let pools: Vec<_> = free.iter().map(|s| s.0).collect();
        let ms = db
            .call("delay", &json!({"session":session,"free":pools}))
            .await?
            .as_u64()
            .unwrap_or(5000);
        tokio::select! {
        _=shutdown.recv()=>break,
        result=&mut listener=>return result?,
        Some(slot)=rx.recv()=>free.push(slot?),
        _=notifications.changed()=>{},
        _=pulse.tick()=>{check(db.call("pulse",&json!({"session":session})).await?==true)?;},
        ()=sleep(Duration::from_millis(ms))=>{}
        }
    }
    while free.len() < 2 {
        free.push(rx.recv().await.unwrap()?);
    }
    for (_, mut slot) in free {
        slot.stop().await?;
    }
    Ok(())
}
