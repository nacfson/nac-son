use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeterministicReplayEnv {
    pub fixed_epoch_ms: i64,
    pub id_seed: u64,
}

impl DeterministicReplayEnv {
    pub fn new(fixed_epoch_ms: i64, id_seed: u64) -> Self {
        Self {
            fixed_epoch_ms,
            id_seed,
        }
    }

    pub fn now_ms(&self) -> i64 {
        self.fixed_epoch_ms
    }

    pub fn next_deterministic_id(&mut self, prefix: &str) -> String {
        let current = self.id_seed;
        self.id_seed = self.id_seed.wrapping_add(1);
        format!("{prefix}-{current:016x}")
    }
}
