//! Bounded diagnostics from helper processes.

use tokio::io::{AsyncRead, AsyncReadExt};

pub const MAX_BYTES: usize = 4096;
pub const OMITTED: &str = "[earlier diagnostics omitted]\n";

/// Keeps the newest diagnostics while its writer is fully drained.
#[derive(Debug, Default)]
pub struct Tail {
    data: Vec<u8>,
    truncated: bool,
}

impl Tail {
    pub fn write(&mut self, chunk: &[u8]) {
        self.data.extend_from_slice(chunk);
        if let Some(over) = self.data.len().checked_sub(MAX_BYTES).filter(|n| *n > 0) {
            self.data.drain(..over);
            self.truncated = true;
        }
    }

    /// Reads until the writer closes its end.
    pub async fn drain(&mut self, reader: &mut (impl AsyncRead + Unpin)) {
        let mut buffer = [0; 4096];
        // A failed read ends the diagnostics; the process's status still counts.
        while let Ok(count @ 1..) = reader.read(&mut buffer).await {
            self.write(&buffer[..count]);
        }
    }

    pub fn text(&self) -> String {
        let text = String::from_utf8_lossy(&self.data);
        if self.truncated {
            format!("{OMITTED}{text}")
        } else {
            text.into_owned()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_a_bounded_tail() {
        let mut tail = Tail::default();
        let mut all = String::new();
        for _ in 0..100 {
            let chunk = "streamed diagnostic".repeat(7);
            all.push_str(&chunk);
            tail.write(chunk.as_bytes());
        }
        assert_eq!(
            tail.text(),
            format!("{OMITTED}{}", &all[all.len() - MAX_BYTES..])
        );
        let mut short = Tail::default();
        short.write(b"short");
        assert_eq!(short.text(), "short");
        let mut large = Tail::default();
        large.write("x".repeat(MAX_BYTES + 1).as_bytes());
        assert!(large.text().starts_with(OMITTED));
    }
}
