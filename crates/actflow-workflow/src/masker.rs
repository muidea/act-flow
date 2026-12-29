use std::collections::BTreeSet;

use aho_corasick::AhoCorasick;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use zeroize::Zeroize;

/// Sliding-window streaming secret masker backed by `aho-corasick` with `ZeroizeOnDrop`.
///
/// Retains up to `max_secret_len - 1` trailing bytes across arbitrary chunk boundaries
/// (flushed on `\n` or EOF) so secrets split across 4 KiB pipe reads are never leaked.
pub struct SecretMasker {
    secrets: Vec<String>,
    automaton: Option<AhoCorasick>,
    max_secret_len: usize,
    pending_tail: String,
}

impl Default for SecretMasker {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for SecretMasker {
    fn drop(&mut self) {
        for s in &mut self.secrets {
            s.zeroize();
        }
        self.pending_tail.zeroize();
    }
}

impl SecretMasker {
    pub fn new() -> Self {
        Self {
            secrets: Vec::new(),
            automaton: None,
            max_secret_len: 0,
            pending_tail: String::new(),
        }
    }

    /// Register a secret and its trimmed / percent-encoded variants.
    pub fn register_secret(&mut self, value: &str) {
        let mut variants = BTreeSet::new();
        if !value.is_empty() {
            variants.insert(value.to_string());
        }
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            variants.insert(trimmed.to_string());
            let encoded = utf8_percent_encode(trimmed, NON_ALPHANUMERIC).to_string();
            if !encoded.is_empty() {
                variants.insert(encoded);
            }
        }
        let mut changed = false;
        for v in variants {
            if !self.secrets.contains(&v) {
                self.max_secret_len = self.max_secret_len.max(v.len());
                self.secrets.push(v);
                changed = true;
            }
        }
        if changed {
            self.rebuild_automaton();
        }
    }

    fn rebuild_automaton(&mut self) {
        if self.secrets.is_empty() {
            self.automaton = None;
        } else {
            self.automaton = AhoCorasick::builder()
                .match_kind(aho_corasick::MatchKind::LeftmostLongest)
                .build(&self.secrets)
                .ok();
        }
    }

    /// Mask a complete line immediately (e.g. after line framing).
    pub fn mask_line(&self, line: &str) -> String {
        match &self.automaton {
            Some(ac) => {
                let replacements = vec!["***"; self.secrets.len()];
                ac.replace_all(line, &replacements)
            }
            None => line.to_string(),
        }
    }

    /// Feed an arbitrary stream chunk; emits safe masked text while holding back up to
    /// `max_secret_len - 1` trailing bytes unless the chunk ends with `\n`.
    pub fn push_chunk(&mut self, chunk: &str) -> String {
        if chunk.is_empty() {
            return String::new();
        }
        self.pending_tail.push_str(chunk);

        if self.pending_tail.ends_with('\n') || self.max_secret_len <= 1 {
            let full = std::mem::take(&mut self.pending_tail);
            return self.mask_line(&full);
        }

        // First mask everything currently accumulated, then hold back tail bytes that might form a prefix.
        let masked = self.mask_line(&self.pending_tail);
        let hold = self.max_secret_len.saturating_sub(1);
        if masked.len() <= hold {
            self.pending_tail = masked;
            return String::new();
        }

        // Find a valid UTF-8 char boundary at or before `masked.len() - hold`.
        let mut split = masked.len() - hold;
        while split > 0 && !masked.is_char_boundary(split) {
            split -= 1;
        }
        let emit = masked[..split].to_string();
        self.pending_tail = masked[split..].to_string();
        emit
    }

    /// Flush remaining buffered tail on EOF.
    pub fn finish(&mut self) -> String {
        let rest = std::mem::take(&mut self.pending_tail);
        self.mask_line(&rest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_secret_split_across_chunk_boundary() {
        let mut masker = SecretMasker::new();
        masker.register_secret("ghp_SUPERSECRET987654");

        let p1 = masker.push_chunk("token is ghp_SUPER");
        let p2 = masker.push_chunk("SECRET987654 done");
        let p3 = masker.finish();
        let combined = format!("{p1}{p2}{p3}");

        assert!(!combined.contains("SUPERSECRET"));
        assert!(combined.contains("token is *** done"));
    }

    #[test]
    fn masks_url_encoded_secret_variant() {
        let mut masker = SecretMasker::new();
        masker.register_secret("a/b+c=d");
        let out = masker.mask_line("url=a%2Fb%2Bc%3Dd");
        assert_eq!(out, "url=***");
    }
}
