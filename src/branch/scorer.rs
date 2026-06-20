//! Rule-based cascade branch scorer (Variant B).
//!
//! Assigns inbound messages to conversation branches using a deterministic
//! cascade: reply chain → topic×temporal score → participant tiebreak → new
//! branch. Pure function over branch profiles — no persistent state.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Instant;

/// Identifies a conversation branch.
pub type BranchId = u64;

/// The state a scorer needs to know about a branch.
pub struct BranchProfile {
    /// User IDs that have participated in this branch.
    pub participants: HashSet<u64>,
    /// Ring buffer of recent message IDs for reply-chain lookup.
    pub message_ids: VecDeque<u64>,
    /// Running topic embedding (from an external embedder).
    pub topic_embedding: Option<Vec<f32>>,
    /// Timestamp of the most recent message in this branch.
    pub last_message_at: Instant,
    /// Median inter-message gap in seconds (from the rate estimator).
    pub median_gap: f64,
}

/// How the assignment decision was made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AssignmentMethod {
    /// The message replied to a message in this branch.
    ReplyChain,
    /// Topic similarity × temporal proximity scored above threshold.
    TopicTemporal,
    /// Participant overlap broke a tie between branches.
    ParticipantTiebreak,
    /// No branch scored above threshold.
    NewBranch,
}

/// The result of scoring a message against all active branches.
#[derive(Debug, Clone)]
pub struct ScoringResult {
    /// The branch this message belongs to, or `None` for a new branch.
    pub branch_id: Option<BranchId>,
    /// How confident the assignment is (0.0–1.0).
    pub confidence: f32,
    /// Which cascade level produced the decision.
    pub method: AssignmentMethod,
}

/// Configuration for the cascade scorer.
#[derive(Debug, Clone)]
pub struct ScorerConfig {
    /// Minimum topic×temporal score to assign to an existing branch.
    pub assignment_threshold: f64,
}

impl Default for ScorerConfig {
    fn default() -> Self {
        Self {
            assignment_threshold: 0.5,
        }
    }
}

/// Scores a message against all active branches using a rule-based cascade.
///
/// Cascade order:
/// 1. Reply chain (deterministic) — if the message replies to a known branch
///    message, assign immediately.
/// 2. Topic × temporal (scored) — cosine similarity of embeddings multiplied
///    by temporal proximity. Highest score above threshold wins.
/// 3. Participant tiebreak — if two branches tie on topic×temporal, the one
///    with higher participant overlap wins.
/// 4. New branch — nothing scored above threshold.
pub fn score_message(
    reply_to: Option<u64>,
    author_id: u64,
    mentions: &[u64],
    topic_embedding: Option<&[f32]>,
    now: Instant,
    branches: &HashMap<BranchId, BranchProfile>,
    config: &ScorerConfig,
) -> ScoringResult {
    if branches.is_empty() {
        return ScoringResult {
            branch_id: None,
            confidence: 1.0,
            method: AssignmentMethod::NewBranch,
        };
    }

    // --- Level 1: Reply chain (deterministic) ---
    if let Some(reply_id) = reply_to {
        for (&bid, profile) in branches {
            if profile.message_ids.contains(&reply_id) {
                return ScoringResult {
                    branch_id: Some(bid),
                    confidence: 1.0,
                    method: AssignmentMethod::ReplyChain,
                };
            }
        }
    }

    // --- Level 2: Topic × temporal (scored) ---
    let mut scored: Vec<(BranchId, f64)> = branches
        .iter()
        .filter_map(|(&bid, profile)| {
            let topic_sim = match (topic_embedding, profile.topic_embedding.as_deref()) {
                (Some(a), Some(b)) => cosine_similarity(a, b),
                _ => 0.0,
            };

            let dt = now
                .duration_since(profile.last_message_at)
                .as_secs_f64();
            let temporal = if profile.median_gap > 0.0 {
                (-dt / profile.median_gap).exp()
            } else {
                0.0
            };

            let combined = topic_sim * temporal;
            if combined >= config.assignment_threshold {
                Some((bid, combined))
            } else {
                None
            }
        })
        .collect();

    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

    if let Some(&(top_bid, top_score)) = scored.first() {
        let has_tie = scored
            .get(1)
            .is_some_and(|&(_, s)| (s - top_score).abs() < 1e-6);

        if !has_tie {
            return ScoringResult {
                branch_id: Some(top_bid),
                confidence: top_score as f32,
                method: AssignmentMethod::TopicTemporal,
            };
        }

        // --- Level 3: Participant tiebreak ---
        let tied: Vec<(BranchId, f64)> = scored
            .iter()
            .take_while(|(_, s)| (s - top_score).abs() < 1e-6)
            .copied()
            .collect();

        let mut best_bid = tied[0].0;
        let mut best_overlap = 0.0f64;

        let msg_participants: HashSet<u64> = std::iter::once(author_id)
            .chain(mentions.iter().copied())
            .collect();

        for &(bid, _) in &tied {
            if let Some(profile) = branches.get(&bid) {
                let overlap = jaccard(&msg_participants, &profile.participants);
                if overlap > best_overlap {
                    best_overlap = overlap;
                    best_bid = bid;
                }
            }
        }

        return ScoringResult {
            branch_id: Some(best_bid),
            confidence: top_score as f32,
            method: AssignmentMethod::ParticipantTiebreak,
        };
    }

    // --- Level 4: New branch ---
    ScoringResult {
        branch_id: None,
        confidence: 1.0,
        method: AssignmentMethod::NewBranch,
    }
}

/// Cosine similarity between two vectors. Returns 0.0 if either is zero-length
/// or the vectors differ in dimension.
pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f64 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }

    let mut dot = 0.0f64;
    let mut norm_a = 0.0f64;
    let mut norm_b = 0.0f64;

    for (&x, &y) in a.iter().zip(b.iter()) {
        let x = f64::from(x);
        let y = f64::from(y);
        dot += x * y;
        norm_a += x * x;
        norm_b += y * y;
    }

    let denom = norm_a.sqrt() * norm_b.sqrt();
    if denom == 0.0 {
        return 0.0;
    }
    dot / denom
}

/// Jaccard index between two sets.
fn jaccard(a: &HashSet<u64>, b: &HashSet<u64>) -> f64 {
    if a.is_empty() && b.is_empty() {
        return 0.0;
    }
    let intersection = a.intersection(b).count() as f64;
    let union = a.union(b).count() as f64;
    intersection / union
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_profile(
        participants: &[u64],
        message_ids: &[u64],
        embedding: Option<Vec<f32>>,
        secs_ago: u64,
        median_gap: f64,
    ) -> BranchProfile {
        BranchProfile {
            participants: participants.iter().copied().collect(),
            message_ids: message_ids.iter().copied().collect(),
            topic_embedding: embedding,
            last_message_at: Instant::now() - std::time::Duration::from_secs(secs_ago),
            median_gap,
        }
    }

    #[test]
    fn reply_chain_wins_immediately() {
        let mut branches = HashMap::new();
        branches.insert(1, make_profile(&[100], &[500, 501, 502], None, 10, 30.0));
        branches.insert(2, make_profile(&[200], &[600, 601], None, 5, 30.0));

        let result = score_message(
            Some(501),
            100,
            &[],
            None,
            Instant::now(),
            &branches,
            &ScorerConfig::default(),
        );

        assert_eq!(result.branch_id, Some(1));
        assert_eq!(result.method, AssignmentMethod::ReplyChain);
        assert!((result.confidence - 1.0).abs() < f64::EPSILON as f32);
    }

    #[test]
    fn topic_temporal_scoring() {
        let emb_a = vec![1.0, 0.0, 0.0];
        let emb_b = vec![0.0, 1.0, 0.0];
        let msg_emb = vec![0.95, 0.05, 0.0];

        let mut branches = HashMap::new();
        branches.insert(1, make_profile(&[100], &[], Some(emb_a), 2, 60.0));
        branches.insert(2, make_profile(&[200], &[], Some(emb_b), 2, 60.0));

        let result = score_message(
            None,
            100,
            &[],
            Some(&msg_emb),
            Instant::now(),
            &branches,
            &ScorerConfig::default(),
        );

        assert_eq!(result.branch_id, Some(1));
        assert_eq!(result.method, AssignmentMethod::TopicTemporal);
    }

    #[test]
    fn new_branch_when_nothing_scores() {
        let emb = vec![1.0, 0.0, 0.0];
        let msg_emb = vec![0.0, 0.0, 1.0]; // orthogonal

        let mut branches = HashMap::new();
        branches.insert(1, make_profile(&[100], &[], Some(emb), 5, 30.0));

        let result = score_message(
            None,
            999,
            &[],
            Some(&msg_emb),
            Instant::now(),
            &branches,
            &ScorerConfig::default(),
        );

        assert_eq!(result.branch_id, None);
        assert_eq!(result.method, AssignmentMethod::NewBranch);
    }

    #[test]
    fn new_branch_with_no_existing_branches() {
        let result = score_message(
            None,
            100,
            &[],
            None,
            Instant::now(),
            &HashMap::new(),
            &ScorerConfig::default(),
        );

        assert_eq!(result.branch_id, None);
        assert_eq!(result.method, AssignmentMethod::NewBranch);
    }

    #[test]
    fn participant_tiebreak() {
        let emb = vec![1.0, 0.0, 0.0];

        let mut branches = HashMap::new();
        branches.insert(
            1,
            make_profile(&[100, 200], &[], Some(emb.clone()), 2, 60.0),
        );
        branches.insert(
            2,
            make_profile(&[100, 200, 300], &[], Some(emb), 2, 60.0),
        );

        let result = score_message(
            None,
            100,
            &[300],
            Some(&[1.0, 0.0, 0.0]),
            Instant::now(),
            &branches,
            &ScorerConfig::default(),
        );

        assert_eq!(result.branch_id, Some(2));
        assert_eq!(result.method, AssignmentMethod::ParticipantTiebreak);
    }

    #[test]
    fn cosine_identical_vectors() {
        let a = [1.0, 2.0, 3.0];
        let sim = cosine_similarity(&a, &a);
        assert!((sim - 1.0).abs() < 1e-10);
    }

    #[test]
    fn cosine_orthogonal_vectors() {
        let a = [1.0, 0.0];
        let b = [0.0, 1.0];
        let sim = cosine_similarity(&a, &b);
        assert!(sim.abs() < 1e-10);
    }

    #[test]
    fn cosine_empty_returns_zero() {
        assert!(cosine_similarity(&[], &[]).abs() < 1e-10);
    }
}
