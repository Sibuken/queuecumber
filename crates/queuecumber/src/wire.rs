use prost::Message;
use std::io::{Error, Result};
pub const MAJOR: u32 = 2;
pub const MAX: usize = 8 << 20;
pub fn check(ok: bool) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::other("invalid executor message"))
    }
}

include!("messages.in");
impl Envelope {
    pub fn validate(&self) -> Result<()> {
        check(self.protocol_major == Some(MAJOR) && self.protocol_minor.unwrap_or_default() == 0)?;
        for id in [
            &self.executor_id,
            &self.worker_session_id,
            &self.correlation_id,
        ] {
            check(id.as_ref().is_some_and(|s| {
                s.len() == 36
                    && s.bytes().enumerate().all(|(i, b)| {
                        if matches!(i, 8 | 13 | 18 | 23) {
                            b == b'-'
                        } else {
                            b.is_ascii_hexdigit()
                        }
                    })
            }))?;
        }
        check(self.valid())
    }
    pub fn parse(b: &[u8]) -> Result<Self> {
        Self::decode(b).map_err(Error::other)
    }
    pub fn frame(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let n = self.encoded_len();
        check(n <= MAX)?;
        let mut b = Vec::with_capacity(n + 4);
        b.extend_from_slice(&(n as u32).to_be_bytes());
        self.encode(&mut b).map_err(Error::other)?;
        Ok(b)
    }
}
pub fn codec() -> Result<()> {
    use std::io::{Read, Write};
    let mut input = std::io::stdin().lock();
    let mut header = [0; 4];
    input.read_exact(&mut header)?;
    let n = u32::from_be_bytes(header) as usize;
    check((1..=MAX).contains(&n))?;
    let mut b = vec![0; n];
    input.read_exact(&mut b)?;
    std::io::stdout().write_all(&Envelope::parse(&b)?.frame()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ac106_rejects_empty_and_ambiguous_envelopes() {
        let id = Some("edc7e0ff-9a77-4255-a4b9-387ab549eafa".to_string());
        let mut env = Envelope {
            protocol_major: Some(MAJOR),
            executor_id: id.clone(),
            worker_session_id: id.clone(),
            correlation_id: id,
            ..Default::default()
        };
        assert!(env.frame().is_err());
        env.ready = Some(Ready { slots: Some(1) });
        assert!(env.frame().is_ok());
        env.drain = Some(Drain::default());
        assert!(env.frame().is_err());
    }
}
