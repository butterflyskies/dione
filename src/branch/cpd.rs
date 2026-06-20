//! Bayesian online change-point detection for conversation branches.
//!
//! Stateless: computes a run-length distribution transiently per message,
//! returning a verdict without owning persistent state. The EWMA layer
//! owns the branch state; this module is pure computation over it.

/// Configuration for the change-point detector.
#[derive(Debug, Clone)]
pub struct CpdConfig {
    /// Expected run length before a change-point (λ). Higher values make the
    /// detector more conservative — it takes more evidence to declare a
    /// change-point.
    pub expected_run_length: f64,
    /// Posterior probability threshold above which a change-point is declared.
    pub changepoint_threshold: f64,
    /// Run-length entries with probability below this are pruned.
    pub prune_threshold: f64,
    /// Hard cap on the run-length distribution size.
    pub max_run_length: usize,
}

impl Default for CpdConfig {
    fn default() -> Self {
        Self {
            expected_run_length: 20.0,
            changepoint_threshold: 0.3,
            prune_threshold: 1e-4,
            max_run_length: 200,
        }
    }
}

/// Result of a change-point detection step.
#[derive(Debug, Clone)]
pub struct ChangePointResult {
    /// Posterior probability that the current message is a change-point.
    pub posterior_changepoint: f64,
    /// Whether the posterior exceeds the configured threshold.
    pub is_changepoint: bool,
    /// MAP (maximum a-posteriori) run-length after this update.
    pub run_length: u32,
}

/// Exponential predictive probability: P(gap | μ) = (1/μ) × exp(-gap/μ).
fn exponential_pdf(gap: f64, mu: f64) -> f64 {
    if mu <= 0.0 {
        return 0.0;
    }
    (1.0 / mu) * (-gap / mu).exp()
}

/// Detects whether the current message represents a change-point using
/// Bayesian online change-point detection with a constant hazard function.
///
/// The hazard rate is `H = 1 / λ` where `λ` is the expected run length.
pub fn detect_changepoint(
    observed_gap: f64,
    rate_estimate: f64,
    _rate_confidence: f32,
    current_run_length: u32,
    channel_prior_rate: f64,
    config: &CpdConfig,
) -> ChangePointResult {
    detect_inner(
        observed_gap,
        rate_estimate,
        current_run_length,
        channel_prior_rate,
        config,
        1.0 / config.expected_run_length,
    )
}

/// Adaptive-hazard variant. The hazard rate decreases as the rate estimate
/// gains confidence: `H = 1 / (λ × (1 + confidence))`. Well-established
/// branches are harder to break.
pub fn detect_changepoint_adaptive(
    observed_gap: f64,
    rate_estimate: f64,
    rate_confidence: f32,
    current_run_length: u32,
    channel_prior_rate: f64,
    config: &CpdConfig,
) -> ChangePointResult {
    let hazard = 1.0 / (config.expected_run_length * (1.0 + f64::from(rate_confidence)));
    detect_inner(
        observed_gap,
        rate_estimate,
        current_run_length,
        channel_prior_rate,
        config,
        hazard,
    )
}

/// Shared implementation for both hazard variants.
fn detect_inner(
    observed_gap: f64,
    rate_estimate: f64,
    current_run_length: u32,
    channel_prior_rate: f64,
    config: &CpdConfig,
    hazard: f64,
) -> ChangePointResult {
    let dist_len = (current_run_length as usize + 1).min(config.max_run_length);

    // Build the prior run-length distribution: a point mass at the current
    // run-length. This is the online approximation — we carry only the MAP
    // run-length between calls rather than the full distribution.
    let mut prior = vec![0.0f64; dist_len + 1];
    if (current_run_length as usize) < prior.len() {
        prior[current_run_length as usize] = 1.0;
    }

    // Predictive probability for a continuation (existing branch rate).
    let pred_growth = exponential_pdf(observed_gap, rate_estimate);
    // Predictive probability under the change-point prior (channel baseline).
    let pred_cp = exponential_pdf(observed_gap, channel_prior_rate);

    // --- Run-length update ---
    let mut new_dist = vec![0.0f64; dist_len + 2];

    // Change-point mass: sum over all prior run-lengths.
    let mut cp_mass = 0.0;
    for r in 0..prior.len() {
        cp_mass += pred_cp * hazard * prior[r];
    }
    new_dist[0] = cp_mass;

    // Growth mass: each run-length grows by 1.
    for r in 0..prior.len() {
        let grown = r + 1;
        if grown < new_dist.len() {
            new_dist[grown] += pred_growth * (1.0 - hazard) * prior[r];
        }
    }

    // Normalize.
    let total: f64 = new_dist.iter().sum();
    if total > 0.0 {
        for p in &mut new_dist {
            *p /= total;
        }
    }

    // Prune low-probability entries.
    for p in &mut new_dist {
        if *p < config.prune_threshold {
            *p = 0.0;
        }
    }

    // Re-normalize after pruning.
    let total: f64 = new_dist.iter().sum();
    if total > 0.0 {
        for p in &mut new_dist {
            *p /= total;
        }
    }

    let posterior_changepoint = new_dist[0];

    // MAP run-length: the index with the highest posterior.
    let map_run_length = new_dist
        .iter()
        .enumerate()
        .max_by(|(_, a), (_, b)| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
        .map(|(i, _)| i as u32)
        .unwrap_or(0);

    ChangePointResult {
        posterior_changepoint,
        is_changepoint: posterior_changepoint > config.changepoint_threshold,
        run_length: map_run_length,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_config() -> CpdConfig {
        CpdConfig::default()
    }

    #[test]
    fn continuation_at_expected_rate() {
        let result = detect_changepoint(
            10.0,  // gap matches rate
            10.0,  // rate estimate
            0.8,   // high confidence
            5,     // mid-run
            60.0,  // channel prior much slower
            &default_config(),
        );
        assert!(
            !result.is_changepoint,
            "a gap matching the rate estimate should not be a change-point, got posterior {:.4}",
            result.posterior_changepoint
        );
        assert!(result.run_length > 0, "run-length should grow");
    }

    #[test]
    fn clear_changepoint_at_extreme_gap() {
        let result = detect_changepoint(
            500.0, // gap = 50× the rate estimate
            10.0,  // rate estimate
            0.9,   // high confidence
            10,    // well into a run
            60.0,  // channel prior
            &default_config(),
        );
        assert!(
            result.is_changepoint,
            "a gap 50× the rate estimate should be a change-point, got posterior {:.4}",
            result.posterior_changepoint
        );
    }

    #[test]
    fn cold_start_zero_run_length() {
        let result = detect_changepoint(
            15.0,
            60.0,  // bootstrap estimate
            0.0,   // no confidence
            0,     // fresh branch
            60.0,  // same as branch (no prior info)
            &default_config(),
        );
        // With zero run-length, the detector should still produce a valid result.
        assert!(result.posterior_changepoint >= 0.0 && result.posterior_changepoint <= 1.0);
    }

    #[test]
    fn adaptive_harder_to_break_confident_branch() {
        let config = default_config();
        let constant = detect_changepoint(
            100.0, 10.0, 0.9, 8, 60.0, &config,
        );
        let adaptive = detect_changepoint_adaptive(
            100.0, 10.0, 0.9, 8, 60.0, &config,
        );
        assert!(
            adaptive.posterior_changepoint <= constant.posterior_changepoint,
            "adaptive hazard should make confident branches harder to break: \
             adaptive={:.4}, constant={:.4}",
            adaptive.posterior_changepoint,
            constant.posterior_changepoint
        );
    }

    #[test]
    fn adaptive_equals_constant_at_zero_confidence() {
        let config = default_config();
        let constant = detect_changepoint(
            50.0, 10.0, 0.0, 5, 60.0, &config,
        );
        let adaptive = detect_changepoint_adaptive(
            50.0, 10.0, 0.0, 5, 60.0, &config,
        );
        let diff = (constant.posterior_changepoint - adaptive.posterior_changepoint).abs();
        assert!(
            diff < 1e-10,
            "at zero confidence, adaptive should equal constant: diff={diff:.12}"
        );
    }

    #[test]
    fn posterior_sums_to_one() {
        let result = detect_changepoint(
            30.0, 10.0, 0.5, 3, 60.0, &default_config(),
        );
        // The returned posterior is just P(r=0). The full distribution (internal)
        // should sum to 1, but we only expose the changepoint mass. Verify it's
        // a valid probability.
        assert!(result.posterior_changepoint >= 0.0 && result.posterior_changepoint <= 1.0);
    }
}
