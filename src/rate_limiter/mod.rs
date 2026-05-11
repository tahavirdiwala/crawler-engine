use dashmap::DashMap;
use governor::{
    clock::DefaultClock,
    state::{InMemoryState, NotKeyed},
    Quota, RateLimiter,
};
use nonzero_ext::nonzero;
use std::num::NonZeroU32;
use std::sync::Arc;
use url::Url;

type HostLimiter = RateLimiter<NotKeyed, InMemoryState, DefaultClock>;

/// Per-host token-bucket rate limiter. Sleeps the caller until a token is available.
#[derive(Clone)]
pub struct PerHostRateLimiter {
    rps: NonZeroU32,
    limiters: Arc<DashMap<String, Arc<HostLimiter>>>,
}

impl PerHostRateLimiter {
    pub fn new(rps: u32) -> Self {
        Self {
            rps: NonZeroU32::new(rps).unwrap_or(nonzero!(1u32)),
            limiters: Arc::new(DashMap::new()),
        }
    }

    pub async fn acquire(&self, url: &str) {
        let host = match Url::parse(url)
            .ok()
            .and_then(|u| u.host_str().map(str::to_owned))
        {
            Some(h) => h,
            None => return,
        };

        let limiter = self
            .limiters
            .entry(host)
            .or_insert_with(|| Arc::new(RateLimiter::direct(Quota::per_second(self.rps))))
            .clone();

        // Async wait until a token is available.
        limiter.until_ready().await;
    }
}
