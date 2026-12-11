use std::time::Duration;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct WriterServerFeedback {
    pub recommended_batch_count: usize,
    pub recommended_batch_bytes: usize,
    pub pressure: f64,
    pub retry_after_ms: u64,
    pub max_frame_bytes: usize,
    /// The appended Key is flagged hot in its Active Range: per-Key ordering
    /// means it cannot be parallelized, so the Writer should spread or shed
    /// load for this Key rather than scaling batch sizes.
    #[serde(default)]
    pub hot_key: bool,
    /// Monotonic placement/route epoch for the target Feed: advances on every
    /// Active Range split, merge, or owner move so SDK Writers can refresh
    /// their cached `(end_exclusive, owner)` table only when topology changes.
    #[serde(default)]
    pub route_epoch: u64,
    /// Server-side in-flight request queue depth at the serving Node.
    #[serde(default)]
    pub queue_depth: u64,
    /// EWMA Active Range commit latency in microseconds at the serving Node.
    #[serde(default)]
    pub commit_latency_us: u64,
}

/// Injectable virtual clock ("time machine") so adaptive and predictive
/// batch tuners can replay a 24-hour or 7-day load curve in milliseconds.
#[derive(Clone, Debug)]
pub struct VirtualClock {
    now_ns: std::sync::Arc<std::sync::atomic::AtomicI64>,
}

impl Default for VirtualClock {
    fn default() -> Self {
        Self::new(0)
    }
}

impl VirtualClock {
    pub const SLOTS_PER_DAY: usize = 96; // 15-minute slots

    pub fn new(start_ns: i64) -> Self {
        Self {
            now_ns: std::sync::Arc::new(std::sync::atomic::AtomicI64::new(start_ns)),
        }
    }

    pub fn now_ns(&self) -> i64 {
        self.now_ns.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn set_ns(&self, ns: i64) {
        self.now_ns.store(ns, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn advance(&self, duration: Duration) {
        let delta = duration.as_nanos().min(i64::MAX as u128) as i64;
        self.now_ns
            .fetch_add(delta, std::sync::atomic::Ordering::Relaxed);
    }

    /// 15-minute slot index within the 24-hour day (`0..96`).
    pub fn slot_of_day(&self) -> usize {
        let day_ns: i64 = 86_400_000_000_000;
        let slot_ns: i64 = 900_000_000_000;
        let rem = self.now_ns().rem_euclid(day_ns);
        ((rem / slot_ns) as usize).min(Self::SLOTS_PER_DAY - 1)
    }
}

/// Per-Writer performance slider from `0.0` (`LATENCY_FIRST`) to `1.0`
/// (`THROUGHPUT_MAX`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PerformanceSlider(f64);

impl PerformanceSlider {
    pub const LATENCY_FIRST: Self = Self(0.0);
    pub const BALANCED: Self = Self(0.5);
    pub const THROUGHPUT_MAX: Self = Self(1.0);

    pub fn new(value: f64) -> Self {
        Self(value.clamp(0.0, 1.0))
    }

    pub fn value(self) -> f64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchPlan {
    pub max_count: usize,
    pub max_bytes: usize,
    pub linger: Duration,
}

#[derive(Clone, Debug)]
pub struct AdaptiveBatchPolicy {
    min_count: usize,
    max_count: usize,
    min_bytes: usize,
    max_bytes: usize,
    target_latency: Duration,
    average_message_bytes: f64,
    retry_rate: f64,
}

impl AdaptiveBatchPolicy {
    pub fn new(
        min_count: usize,
        max_count: usize,
        min_bytes: usize,
        max_bytes: usize,
        target_latency: Duration,
    ) -> Self {
        Self {
            min_count: min_count.max(1),
            max_count: max_count.max(min_count.max(1)),
            min_bytes: min_bytes.max(1),
            max_bytes: max_bytes.max(min_bytes.max(1)),
            target_latency,
            average_message_bytes: min_bytes.max(1) as f64,
            retry_rate: 0.0,
        }
    }

    pub fn observe_message(&mut self, bytes: usize) {
        self.average_message_bytes = self.average_message_bytes * 0.8 + bytes.max(1) as f64 * 0.2;
    }

    pub fn observe_retry(&mut self, retried: bool) {
        let sample = if retried { 1.0 } else { 0.0 };
        self.retry_rate = self.retry_rate * 0.9 + sample * 0.1;
    }

    pub fn plan(&self, feedback: Option<&WriterServerFeedback>) -> BatchPlan {
        let pressure = feedback.map_or(0.0, |value| value.pressure.clamp(0.0, 1.0));
        let retry_penalty = (1.0 - self.retry_rate.clamp(0.0, 0.9)).max(0.1);
        let pressure_penalty = (1.0 - pressure * 0.8).max(0.2);
        let server_bytes = feedback
            .map(|value| value.recommended_batch_bytes.min(value.max_frame_bytes))
            .unwrap_or(self.max_bytes);
        let max_bytes = ((server_bytes as f64 * pressure_penalty * retry_penalty) as usize)
            .clamp(self.min_bytes, self.max_bytes);
        let size_count = (max_bytes as f64 / self.average_message_bytes.max(1.0)) as usize;
        let server_count = feedback
            .map(|value| value.recommended_batch_count)
            .unwrap_or(self.max_count);
        let max_count = size_count
            .min(server_count)
            .clamp(self.min_count, self.max_count);
        let retry_delay = feedback.map_or(0, |value| value.retry_after_ms);
        BatchPlan {
            max_count,
            max_bytes,
            linger: self.target_latency.max(Duration::from_millis(retry_delay)),
        }
    }
}

/// Adaptive + time-of-day predictive client batch tuner driven by a
/// [`VirtualClock`] and [`PerformanceSlider`].
#[derive(Clone, Debug)]
pub struct PredictiveAutoTuner {
    clock: VirtualClock,
    slider: PerformanceSlider,
    max_batch: usize,
    max_linger: Duration,
    recent_rate_per_sec: f64,
    slot_rates: [f64; VirtualClock::SLOTS_PER_DAY],
    congestion_clamp: Option<usize>,
}

impl PredictiveAutoTuner {
    pub fn new(
        clock: VirtualClock,
        slider: PerformanceSlider,
        max_batch: usize,
        max_linger: Duration,
    ) -> Self {
        Self {
            clock,
            slider,
            max_batch: max_batch.max(1),
            max_linger,
            recent_rate_per_sec: 0.0,
            slot_rates: [0.0; VirtualClock::SLOTS_PER_DAY],
            congestion_clamp: None,
        }
    }

    /// Record an observed arrival batch (`records` over `window`) at the
    /// current virtual-clock slot and fold optional server feedback.
    pub fn observe(
        &mut self,
        records: usize,
        window: Duration,
        feedback: Option<&WriterServerFeedback>,
    ) {
        let secs = window.as_secs_f64().max(0.001);
        let rate = records as f64 / secs;
        self.recent_rate_per_sec = self.recent_rate_per_sec * 0.7 + rate * 0.3;
        let slot = self.clock.slot_of_day();
        let prev = self.slot_rates[slot];
        self.slot_rates[slot] = if prev == 0.0 {
            rate
        } else {
            prev * 0.6 + rate * 0.4
        };
        if let Some(fb) = feedback {
            if fb.hot_key
                || fb.pressure > 0.75
                || fb.queue_depth > 64
                || fb.commit_latency_us > 100_000
            {
                self.congestion_clamp = Some(fb.recommended_batch_count.max(1));
            } else {
                self.congestion_clamp = None;
            }
        }
    }

    /// Compute `(batch_cap, linger)` at the current virtual clock instant.
    /// A trickle with no learned slot torrent returns `(1, Duration::ZERO)`
    /// (send immediately); a live or predicted torrent scales batch_cap and
    /// linger with the slider (`0.0` latency-first .. `1.0` throughput-max).
    pub fn evaluate(&self, in_flight: usize) -> (usize, Duration) {
        let slot_rate = self.slot_rates[self.clock.slot_of_day()];
        let effective_rate = self.recent_rate_per_sec.max(slot_rate);
        if in_flight == 0 && effective_rate < 50.0 {
            return (1, Duration::ZERO);
        }
        let intensity = (effective_rate / 10_000.0).clamp(0.05, 1.0);
        let s = self.slider.value();
        let raw_cap = ((self.max_batch as f64) * intensity * (0.25 + 0.75 * s)).round() as usize;
        let mut cap = raw_cap.clamp(1, self.max_batch);
        if let Some(clamp) = self.congestion_clamp {
            cap = cap.min(clamp);
        }
        let linger_nanos = ((self.max_linger.as_nanos() as f64) * intensity * s) as u64;
        (cap, Duration::from_nanos(linger_nanos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_batching_adapts_to_message_size_pressure_and_retry_feedback() {
        let mut policy =
            AdaptiveBatchPolicy::new(1, 100, 1024, 1_000_000, Duration::from_millis(5));
        for _ in 0..10 {
            policy.observe_message(100_000);
        }
        let normal = policy.plan(None);
        assert!(normal.max_count < 100);
        let feedback = WriterServerFeedback {
            recommended_batch_count: 20,
            recommended_batch_bytes: 100_000,
            pressure: 0.8,
            retry_after_ms: 50,
            max_frame_bytes: 64_000,
            hot_key: false,
            route_epoch: 0,
            queue_depth: 0,
            commit_latency_us: 0,
        };
        policy.observe_retry(true);
        let pressured = policy.plan(Some(&feedback));
        assert!(pressured.max_count <= 20);
        assert!(pressured.max_bytes <= 64_000);
        assert_eq!(pressured.linger, Duration::from_millis(50));
    }

    #[test]
    fn time_machine_virtual_clock_learns_daily_torrent_and_anticipates_on_day_two() {
        let day_ns: i64 = 86_400_000_000_000;
        let hour_ns: i64 = 3_600_000_000_000;
        let clock = VirtualClock::new(0);
        let mut tuner = PredictiveAutoTuner::new(
            clock.clone(),
            PerformanceSlider::THROUGHPUT_MAX,
            512,
            Duration::from_millis(20),
        );
        // 03:00 on Day 1: idle trickle -> sends immediately (linger == 0).
        clock.set_ns(3 * hour_ns);
        tuner.observe(2, Duration::from_secs(1), None);
        assert_eq!(tuner.evaluate(0), (1, Duration::ZERO));

        // 09:00 on Day 1: morning torrent (20,000 rec/s).
        clock.set_ns(9 * hour_ns);
        for _ in 0..5 {
            tuner.observe(2_000, Duration::from_millis(100), None);
        }
        let (busy_cap, busy_linger) = tuner.evaluate(1);
        assert_eq!(busy_cap, 512);
        assert!(busy_linger >= Duration::from_millis(15));

        // Overnight quiet period decays recent_rate_per_sec back to trickle.
        for h in 20..24 {
            clock.set_ns(h * hour_ns);
            for _ in 0..10 {
                tuner.observe(1, Duration::from_secs(1), None);
            }
        }
        assert_eq!(tuner.evaluate(0), (1, Duration::ZERO));

        // Advance time machine to 09:00 on Day 2 BEFORE any new torrent arrives:
        // the learned slot rate pre-scales batch_cap and linger immediately!
        clock.set_ns(day_ns + 9 * hour_ns);
        let (anticipated_cap, anticipated_linger) = tuner.evaluate(0);
        assert!(anticipated_cap >= 256);
        assert!(anticipated_linger > Duration::ZERO);
    }
}
