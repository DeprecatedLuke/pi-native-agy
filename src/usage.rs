use serde_json::{Value, json};

#[derive(Default, Clone, Copy)]
struct Segment {
    prompt: Option<u64>,
    cached: u64,
    written: u64,
    candidates: u64,
    thoughts: u64,
    total: Option<u64>,
}

impl Segment {
    // Frames in one segment are cumulative patches, not additive deltas.
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    fn merge(&mut self, m: &Value) {
        let n = |key: &str| m[key].as_u64();
        let prompt = n("promptTokenCount");
        let candidates = n("candidatesTokenCount");
        let thoughts = n("thoughtsTokenCount");
        if (prompt.is_some() && prompt != self.prompt)
            || candidates.is_some_and(|c| c != self.candidates)
            || thoughts.is_some_and(|c| c != self.thoughts)
        {
            self.total = None;
        }
        self.candidates = candidates.unwrap_or(self.candidates);
        self.thoughts = thoughts.unwrap_or(self.thoughts);
        self.cached = n("cachedContentTokenCount").unwrap_or(self.cached);
        self.written = n("cacheWriteTokenCount").unwrap_or(self.written);
        self.total = n("totalTokenCount").or(self.total);
        self.prompt = prompt
            .or(self.prompt)
            .or_else(|| self.total.map(|t| t.saturating_sub(self.output())));
    }

    fn output(self) -> u64 {
        self.candidates.saturating_add(self.thoughts)
    }

    fn context(self) -> u64 {
        self.total.unwrap_or_else(|| {
            self.prompt
                .unwrap_or_default()
                .saturating_add(self.output())
        })
    }
}

#[derive(Default)]
pub struct Usage {
    current: Segment,
    input: u64,
    read: u64,
    write: u64,
    output: u64,
    thoughts: u64,
    total: u64,
    context: u64,
}

impl Usage {
    // ACP returns already separated input and cache counts at end_turn.
    // usage_update.used is window occupancy, not a billable token delta.
    pub fn acp(&mut self, m: &Value, occupied: Option<u64>) {
        let n = |k: &str| m[k].as_u64().unwrap_or_default();
        let input = n("inputTokens");
        let output = n("outputTokens");
        let read = n("cachedReadTokens");
        let written = n("cachedWriteTokens");
        self.input = self.input.saturating_add(input);
        self.output = self.output.saturating_add(output);
        self.read = self.read.saturating_add(read);
        self.write = self.write.saturating_add(written);
        self.thoughts = self.thoughts.saturating_add(n("thoughtTokens"));
        let total = input
            .saturating_add(output)
            .saturating_add(read)
            .saturating_add(written);
        self.total = self.total.saturating_add(total);
        self.context = occupied.unwrap_or(total);
    }

    #[cfg(all(debug_assertions, feature = "fixtures"))]
    pub fn merge(&mut self, m: &Value) {
        self.current.merge(m);
    }

    // Continuations include the preceding response in their context. Charge
    // all segments once, but expose only the most recent context window.
    pub fn advance(&mut self) {
        let s = std::mem::take(&mut self.current);
        let prompt = s.prompt.unwrap_or_default();
        let read = s.cached.min(prompt);
        let write = s.written.min(prompt - read);
        self.input = self.input.saturating_add(prompt - read - write);
        self.read = self.read.saturating_add(read);
        self.write = self.write.saturating_add(write);
        self.output = self.output.saturating_add(s.output());
        self.thoughts = self.thoughts.saturating_add(s.thoughts);
        self.total = self.total.saturating_add(s.context());
        if s.prompt.is_some() || s.output() != 0 || s.total.is_some() {
            self.context = s.context();
        }
    }

    pub fn snapshot(&self, price: &Value) -> Value {
        let mut counts = Self { ..*self };
        counts.advance();
        let cost =
            |key: &str, n: u64| price[key].as_f64().unwrap_or_default() * n as f64 / 1_000_000.0;
        let input = cost("input", counts.input);
        let output = cost("output", counts.output);
        let read = cost("cacheRead", counts.read);
        let write = cost("cacheWrite", counts.write);
        json!({
            "input": counts.input, "output": counts.output,
            "cacheRead": counts.read, "cacheWrite": counts.write,
            "reasoningTokens": counts.thoughts,
            "totalTokens": counts.total, "contextTokens": counts.context,
            "cost": {"input":input, "output":output, "cacheRead":read, "cacheWrite":write,
                     "total":input+output+read+write}
        })
    }
}
