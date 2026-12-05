use crate::Rejection;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};

pub(crate) struct Budget {
    reserved_bytes: AtomicU64,
    max_bytes: u64,
}

impl Budget {
    pub(crate) fn new(max_bytes: u64) -> Self {
        Self {
            reserved_bytes: AtomicU64::new(0),
            max_bytes,
        }
    }
}

/// Holds a charge against the shared in-flight byte budget until dropped.
pub struct Reservation {
    budget: Arc<Budget>,
    reserved_bytes: u64,
}

impl Reservation {
    pub(crate) fn new(budget: Arc<Budget>) -> Self {
        Self {
            budget,
            reserved_bytes: 0,
        }
    }

    pub fn add(&mut self, amount: usize) -> Result<(), Rejection> {
        let amount = u64::try_from(amount).map_err(|_| Rejection::Busy)?;
        self.budget
            .reserved_bytes
            .fetch_update(Relaxed, Relaxed, |before| {
                before
                    .checked_add(amount)
                    .filter(|&after| after <= self.budget.max_bytes)
            })
            .map_err(|_| Rejection::Busy)?;
        self.reserved_bytes += amount;
        Ok(())
    }

    pub(crate) fn shrink_to(&mut self, target: usize) {
        let target = u64::try_from(target).unwrap_or(u64::MAX);
        if let Some(release) = self.reserved_bytes.checked_sub(target)
            && release != 0
        {
            self.budget.reserved_bytes.fetch_sub(release, Relaxed);
            self.reserved_bytes = target;
        }
    }

    pub(crate) fn covers(&self, budget: &Arc<Budget>, bytes: usize) -> bool {
        Arc::ptr_eq(&self.budget, budget) && self.reserved_bytes >= bytes as u64
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget
            .reserved_bytes
            .fetch_sub(self.reserved_bytes, Relaxed);
    }
}
