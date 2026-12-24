use super::{Error, Worker};
use crate::model::Subscription;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Priority {
    Low,
    #[default]
    Normal,
    High,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CachePolicy {
    pub(crate) max_bytes: u64,
    pub(crate) priority: Priority,
    pub(crate) auto_trim: bool,
}

/// Keep a trim cycle alive across bounded batches. Its stop threshold
/// also governs admission after a stream budget suspension.
#[derive(Default)]
pub(super) struct Trim {
    limit: u64,
    pending: bool,
}

impl Trim {
    pub(super) fn new(policy: CachePolicy, enabled: bool) -> Self {
        Self {
            limit: if enabled && policy.auto_trim {
                policy.max_bytes
            } else {
                0
            },
            pending: false,
        }
    }

    pub(super) fn request(&mut self) {
        self.pending = self.limit != 0;
    }

    fn target(&self) -> u64 {
        self.limit - self.limit.div_ceil(20)
    }

    // A single batch, clear, expiry or quarantine can reach the target.
    // Do not let subsequent growth below 98% revive that completed cycle.
    pub(super) fn settled(&mut self, used: u64) {
        if self.pending && used <= self.target() {
            self.pending = false;
        }
    }

    pub(super) fn due(&mut self, used: u64) -> u64 {
        if self.limit == 0 || (!self.pending && used < self.limit - self.limit / 50) {
            return 0;
        }
        let remaining = used.saturating_sub(self.target());
        self.pending = remaining > 0;
        remaining
    }
}

impl CachePolicy {
    pub(super) fn is_default(&self) -> bool {
        *self == Self::default()
    }

    pub(super) fn validate(self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.max_bytes < (1 << 53),
            "max_bytes exceeds the supported integer range"
        );
        anyhow::ensure!(
            !self.auto_trim || self.max_bytes > 0,
            "auto_trim requires a positive max_bytes"
        );
        Ok(())
    }

    pub(super) fn capped(self, bytes: u64, suspended: bool) -> bool {
        let limit = self.max_bytes;
        limit != 0 && limit.saturating_sub(bytes) < if suspended { limit.div_ceil(20) } else { 1 }
    }

    // Leave 5% per priority step, plus a 5% resumption margin. For disk
    // space the percentage is relative to the configured free-space floor.
    pub(super) fn reserved(
        self,
        highest: Priority,
        suspended: bool,
        limit: u64,
        headroom: u64,
    ) -> bool {
        if limit == 0 || self.priority >= highest {
            return false;
        }
        let steps = (highest as u64 - self.priority as u64) + u64::from(suspended);
        u128::from(headroom) * 20 <= u128::from(limit) * u128::from(steps)
    }
}

pub(super) fn version(config: &Subscription, policy: CachePolicy, enabled: bool) -> String {
    // Hash only saved intent. Ticks, pressure and startup never change the tag.
    let bytes = serde_json::to_vec(&(config, policy, enabled)).expect("serializable configuration");
    format!("{:x}", Sha256::digest(bytes))
}

// Separate administrative intent from the evolving sealed revision. The
// random manifest version also separates two incarnations of the same ID.
pub(super) fn mutation(config_version: &str, manifest: u128, open: bool) -> String {
    let hash = Sha256::new()
        .chain_update(config_version.as_bytes())
        .chain_update(manifest.to_be_bytes())
        .chain_update([u8::from(open)]);
    format!("{:x}", hash.finalize())
}

pub(crate) fn aggregate(tags: impl IntoIterator<Item = impl AsRef<str>>) -> String {
    let mut hash = Sha256::new();
    for tag in tags {
        hash.update(tag.as_ref().as_bytes());
    }
    format!("{:x}", hash.finalize())
}

pub(super) fn check_mutation(
    workers: &super::Workers,
    id: Option<&str>,
    expected: &str,
) -> Result<(), Error> {
    let current = match id {
        Some(id) => workers
            .get(id)
            .ok_or(Error::Precondition)?
            .mutation_version(),
        None => aggregate(workers.values().map(Worker::mutation_version)),
    };
    (expected == current)
        .then_some(())
        .ok_or(Error::Precondition)
}

#[derive(Default)]
pub enum Condition {
    #[default]
    Any,
    New,
    Match(String),
}

impl Condition {
    pub(super) fn check(&self, existing: Option<&Worker>) -> Result<(), Error> {
        let valid = match self {
            Self::Any => true,
            Self::New => existing.is_none(),
            Self::Match(tag) => {
                existing.is_some_and(|w| *tag == version(&w.config, w.cache_policy, w.enabled))
            }
        };
        valid.then_some(()).ok_or(Error::Precondition)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_finishes_a_batch_below_the_start_threshold() {
        let policy = CachePolicy {
            max_bytes: 100,
            auto_trim: true,
            ..Default::default()
        };
        let mut trim = Trim::new(policy, true);
        assert_eq!(trim.due(97), 0);
        assert_eq!(trim.due(113), 18);
        // First tick removed its maximum of 16 equally sized archives.
        assert_eq!(trim.due(97), 2);
        assert_eq!(trim.due(95), 0);
        assert_eq!(trim.due(97), 0);
        // Expiry can reclaim some headroom before the first suspension tick.
        trim.request();
        assert_eq!(trim.due(96), 1);
        trim.settled(94);
        assert_eq!(trim.due(97), 0);
        trim.request();
        trim.settled(0);
        assert_eq!(trim.due(97), 0);
        assert_eq!(Trim::new(policy, false).due(113), 0);
        let mut disabled = Trim::new(
            CachePolicy {
                auto_trim: false,
                ..policy
            },
            true,
        );
        disabled.request();
        assert_eq!(disabled.due(113), 0);
    }

    #[test]
    fn budget_limits_and_priority_reserve_have_hysteresis() {
        let policy = CachePolicy {
            priority: Priority::Low,
            max_bytes: 100,
            auto_trim: true,
        };
        assert!(policy.validate().is_ok());
        assert!(
            CachePolicy {
                max_bytes: 0,
                ..policy
            }
            .validate()
            .is_err()
        );
        assert!(!policy.capped(99, false));
        assert!(policy.capped(100, false));
        assert!(policy.capped(96, true));
        assert!(!policy.capped(95, true));
        assert!(policy.reserved(Priority::High, false, 100, 10));
        assert!(!policy.reserved(Priority::Normal, false, 100, 10));
        assert!(policy.reserved(Priority::Normal, true, 100, 10));
        assert!(!policy.reserved(Priority::Low, false, 100, 1));
        assert!(!policy.reserved(Priority::High, true, 0, 0));
        assert!(!policy.reserved(Priority::High, true, u64::MAX, u64::MAX));
    }
}
