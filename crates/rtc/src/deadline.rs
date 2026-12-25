//! str0m spaces packets within a frame at sub-millisecond intervals. Rounding
//! each deadline up to Tokio's millisecond tick compounds across a burst.
//! Each shard registers one reusable timerfd with its existing Tokio reactor.

use std::{io, os::fd::OwnedFd, time::Instant};

use rustix::time::{
    Itimerspec, TimerfdClockId, TimerfdFlags, TimerfdTimerFlags, Timespec, timerfd_create, timerfd_settime,
};
use tokio::io::unix::AsyncFd;

pub(super) struct Deadline(AsyncFd<OwnedFd>);

impl Deadline {
    pub fn new() -> io::Result<Self> {
        let fd = timerfd_create(TimerfdClockId::Monotonic, TimerfdFlags::CLOEXEC | TimerfdFlags::NONBLOCK)?;
        AsyncFd::new(fd).map(Self)
    }

    pub async fn wait(&self, deadline: Instant) {
        if let Err(e) = self.arm_and_wait(deadline).await {
            tracing::warn!("media timer unavailable: {e}");
            tokio::time::sleep_until(deadline.into()).await;
        }
    }

    async fn arm_and_wait(&self, deadline: Instant) -> io::Result<()> {
        let delay = deadline.saturating_duration_since(Instant::now());
        // A zero timerfd interval would disarm the timer.
        if delay.is_zero() {
            return Ok(());
        }
        let spec = Itimerspec {
            it_interval: Timespec::default(),
            it_value: Timespec { tv_sec: delay.as_secs() as i64, tv_nsec: delay.subsec_nanos().into() },
        };
        timerfd_settime(self.0.get_ref(), TimerfdTimerFlags::empty(), &spec)?;
        // Rearming supersedes a cancelled wait. A stale readiness notification
        // is cleared by try_io if the new expiration has not fired yet.
        loop {
            let mut ready = self.0.readable().await?;
            match ready.try_io(|fd| rustix::io::read(fd.get_ref(), &mut [0u8; 8]).map_err(io::Error::from)) {
                Ok(result) => {
                    ready.clear_ready();
                    return result.map(|_| ());
                }
                Err(_) => continue,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn cancelled_wait_can_be_rearmed() {
        let timer = Deadline::new().unwrap();
        let later = Instant::now() + Duration::from_secs(30);
        assert!(tokio::time::timeout(Duration::from_millis(1), timer.wait(later)).await.is_err());
        let target = Instant::now() + Duration::from_micros(300);
        tokio::time::timeout(Duration::from_secs(1), timer.wait(target)).await.unwrap();
        assert!(Instant::now() >= target);
        timer.wait(target).await;
    }
}
