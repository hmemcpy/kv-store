use crate::Rejection;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};

pub(crate) struct Budget {
    used: AtomicU64,
    limit: u64,
}

impl Budget {
    pub(crate) fn new(limit: u64) -> Self {
        Self {
            used: AtomicU64::new(0),
            limit,
        }
    }
}

/// Holds a charge against the shared in-flight byte budget until dropped.
pub struct Reservation {
    budget: Arc<Budget>,
    bytes: u64,
}

impl Reservation {
    pub(crate) fn new(budget: Arc<Budget>) -> Self {
        Self { budget, bytes: 0 }
    }

    pub fn add(&mut self, amount: usize) -> Result<(), Rejection> {
        let amount = u64::try_from(amount).map_err(|_| Rejection::Busy)?;
        self.budget
            .used
            .fetch_update(Relaxed, Relaxed, |before| {
                before
                    .checked_add(amount)
                    .filter(|&after| after <= self.budget.limit)
            })
            .map_err(|_| Rejection::Busy)?;
        self.bytes += amount;
        Ok(())
    }

    pub(crate) fn shrink_to(&mut self, target: usize) {
        let target = u64::try_from(target).unwrap_or(u64::MAX);
        if let Some(release) = self.bytes.checked_sub(target)
            && release != 0
        {
            self.budget.used.fetch_sub(release, Relaxed);
            self.bytes = target;
        }
    }

    pub(crate) fn covers(&self, budget: &Arc<Budget>, bytes: usize) -> bool {
        Arc::ptr_eq(&self.budget, budget) && self.bytes >= bytes as u64
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Relaxed);
    }
}
