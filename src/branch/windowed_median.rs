//! Windowed median rate estimator for conversation branches.
//!
//! Maintains a sliding window of recent inter-message gaps and returns the
//! median as the rate estimate. Robust to outliers — a single anomalous gap
//! does not skew the estimate the way a smoothed average would.

use std::collections::VecDeque;
use std::time::Instant;

/// A rate estimator that tracks the median gap over a sliding window.
#[derive(Debug, Clone)]
pub struct WindowedMedianEstimator {
    window: VecDeque<f64>,
    window_size: usize,
    initial_estimate: f64,
    last_observation: Option<Instant>,
    observation_count: u32,
}

/// Trait for interchangeable rate estimators.
pub trait RateEstimator {
    /// Records a new observed gap and updates the estimate.
    fn update(&mut self, observed_gap: f64, now: Instant);

    /// Returns the current rate estimate in seconds.
    fn rate_estimate(&self) -> f64;

    /// Returns a confidence score in `[0.0, 1.0]` based on how full the
    /// observation window is.
    fn confidence(&self) -> f32;

    /// Returns the total number of observations recorded.
    fn observation_count(&self) -> u32;
}

impl WindowedMedianEstimator {
    /// Creates a new estimator with the given window size and bootstrap default.
    pub fn new(window_size: usize, initial_estimate: f64) -> Self {
        let window_size = window_size.max(1);
        Self {
            window: VecDeque::with_capacity(window_size),
            window_size,
            initial_estimate,
            last_observation: None,
            observation_count: 0,
        }
    }
}

impl RateEstimator for WindowedMedianEstimator {
    fn update(&mut self, observed_gap: f64, now: Instant) {
        if self.window.len() >= self.window_size {
            self.window.pop_front();
        }
        self.window.push_back(observed_gap);
        self.last_observation = Some(now);
        self.observation_count = self.observation_count.saturating_add(1);
    }

    fn rate_estimate(&self) -> f64 {
        if self.window.is_empty() {
            return self.initial_estimate;
        }
        median(&self.window)
    }

    fn confidence(&self) -> f32 {
        let fill = self.window.len() as f32 / self.window_size as f32;
        fill.min(1.0)
    }

    fn observation_count(&self) -> u32 {
        self.observation_count
    }
}

/// Computes the median of a non-empty slice without mutating the source.
fn median(values: &VecDeque<f64>) -> f64 {
    let mut sorted: Vec<f64> = values.iter().copied().collect();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let len = sorted.len();
    if len % 2 == 1 {
        sorted[len / 2]
    } else {
        (sorted[len / 2 - 1] + sorted[len / 2]) / 2.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> Instant {
        Instant::now()
    }

    #[test]
    fn empty_returns_initial_estimate() {
        let est = WindowedMedianEstimator::new(10, 60.0);
        assert!((est.rate_estimate() - 60.0).abs() < f64::EPSILON);
        assert!((est.confidence() - 0.0).abs() < f32::EPSILON);
        assert_eq!(est.observation_count(), 0);
    }

    #[test]
    fn single_observation() {
        let mut est = WindowedMedianEstimator::new(10, 60.0);
        est.update(5.0, now());
        assert!((est.rate_estimate() - 5.0).abs() < f64::EPSILON);
        assert!((est.confidence() - 0.1).abs() < f32::EPSILON);
        assert_eq!(est.observation_count(), 1);
    }

    #[test]
    fn median_of_odd_window() {
        let mut est = WindowedMedianEstimator::new(10, 60.0);
        for gap in [10.0, 20.0, 30.0, 40.0, 50.0] {
            est.update(gap, now());
        }
        assert!((est.rate_estimate() - 30.0).abs() < f64::EPSILON);
    }

    #[test]
    fn median_of_even_window() {
        let mut est = WindowedMedianEstimator::new(10, 60.0);
        for gap in [10.0, 20.0, 30.0, 40.0] {
            est.update(gap, now());
        }
        assert!((est.rate_estimate() - 25.0).abs() < f64::EPSILON);
    }

    #[test]
    fn window_rollover_drops_oldest() {
        let mut est = WindowedMedianEstimator::new(3, 60.0);
        est.update(10.0, now());
        est.update(20.0, now());
        est.update(30.0, now());
        assert!((est.rate_estimate() - 20.0).abs() < f64::EPSILON);

        est.update(100.0, now());
        // Window is now [20.0, 30.0, 100.0], median = 30.0.
        assert!((est.rate_estimate() - 30.0).abs() < f64::EPSILON);
        assert_eq!(est.observation_count(), 4);
    }

    #[test]
    fn outlier_robustness() {
        let mut est = WindowedMedianEstimator::new(5, 60.0);
        for gap in [10.0, 11.0, 12.0, 10.0, 5000.0] {
            est.update(gap, now());
        }
        // Median of [10.0, 10.0, 11.0, 12.0, 5000.0] = 11.0.
        assert!((est.rate_estimate() - 11.0).abs() < f64::EPSILON);
    }

    #[test]
    fn confidence_reaches_one_when_full() {
        let mut est = WindowedMedianEstimator::new(4, 60.0);
        est.update(1.0, now());
        assert!((est.confidence() - 0.25).abs() < f32::EPSILON);
        est.update(2.0, now());
        assert!((est.confidence() - 0.5).abs() < f32::EPSILON);
        est.update(3.0, now());
        assert!((est.confidence() - 0.75).abs() < f32::EPSILON);
        est.update(4.0, now());
        assert!((est.confidence() - 1.0).abs() < f32::EPSILON);
        est.update(5.0, now());
        assert!((est.confidence() - 1.0).abs() < f32::EPSILON);
    }

    #[test]
    fn window_size_clamped_to_one() {
        let mut est = WindowedMedianEstimator::new(0, 60.0);
        est.update(42.0, now());
        assert!((est.rate_estimate() - 42.0).abs() < f64::EPSILON);
        assert!((est.confidence() - 1.0).abs() < f32::EPSILON);
    }
}
