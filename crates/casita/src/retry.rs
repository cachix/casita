//! Schedule retries between completed attempts. The operation decides which
//! failures permit replay and which resources must survive until the next try.
//! Waiting never spawns a task or wraps an in-flight operation in a timeout.

mod interval;
mod policy;
mod scheduler;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;

pub(crate) use interval::{ExponentialRetryBackoff, RetryInterval};
pub(crate) use policy::RetryPolicy;
