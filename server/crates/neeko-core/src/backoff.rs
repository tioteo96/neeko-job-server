//! Retry backoff: exponential with full jitter (`docs/SPEC.md` §4.2).
//!
//! ```text
//! delay = random_uniform(0, min(cap, base × 2^(attempt − 1)))
//! ```

use chrono::TimeDelta;
use rand::Rng;

use crate::model::Backoff;

/// Exponents above this no longer change the result (the cap is at most `i32::MAX`
/// seconds and the base at least 1) and would only risk overflow.
const MAX_EXPONENT: i32 = 30;

/// Upper bound of the delay after failed attempt number `attempt` (1-based), in
/// seconds: `min(cap, base × 2^(attempt − 1))`.
pub fn backoff_ceiling(backoff: Backoff, attempt: i32) -> i64 {
    let exponent = (attempt - 1).clamp(0, MAX_EXPONENT);
    let grown = i64::from(backoff.base_seconds) << exponent;
    grown.min(i64::from(backoff.cap_seconds)).max(0)
}

/// The delay for a given jitter `fraction` in `[0, 1)`: `fraction × ceiling`, to the
/// microsecond. The store's single-statement `fail` computes the same expression in
/// SQL from a fraction drawn in Rust; a store test pins the two together.
pub fn backoff_delay_at(backoff: Backoff, attempt: i32, fraction: f64) -> TimeDelta {
    let fraction = fraction.clamp(0.0, 1.0);
    #[allow(clippy::cast_precision_loss)] // ceilings are far below 2^52 seconds
    let micros = (fraction * backoff_ceiling(backoff, attempt) as f64 * 1e6).round();
    #[allow(clippy::cast_possible_truncation)] // bounded by i32::MAX seconds in micros
    TimeDelta::microseconds(micros as i64)
}

/// Draw the delay after failed attempt number `attempt` from `rng` (full jitter).
pub fn backoff_delay<R: Rng + ?Sized>(backoff: Backoff, attempt: i32, rng: &mut R) -> TimeDelta {
    backoff_delay_at(backoff, attempt, rng.gen::<f64>())
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::SeedableRng;

    use super::*;

    const DEFAULT: Backoff = Backoff {
        base_seconds: 5,
        cap_seconds: 600,
    };

    #[test]
    fn ceiling_doubles_then_caps() {
        let ceilings: Vec<i64> = (1..=10).map(|a| backoff_ceiling(DEFAULT, a)).collect();
        assert_eq!(ceilings, [5, 10, 20, 40, 80, 160, 320, 600, 600, 600]);
    }

    #[test]
    fn ceiling_survives_extreme_inputs() {
        let huge = Backoff {
            base_seconds: 3600,
            cap_seconds: i32::MAX,
        };
        assert_eq!(backoff_ceiling(huge, 1), 3600);
        assert_eq!(backoff_ceiling(huge, 100), i64::from(i32::MAX));
        assert_eq!(backoff_ceiling(huge, i32::MAX), i64::from(i32::MAX));
        // attempt 0 or negative never happens (attempts start at 1) but must not panic
        assert_eq!(backoff_ceiling(DEFAULT, 0), 5);
        assert_eq!(backoff_ceiling(DEFAULT, -3), 5);
    }

    #[test]
    fn delay_at_scales_the_ceiling() {
        assert_eq!(backoff_delay_at(DEFAULT, 3, 0.0), TimeDelta::zero());
        assert_eq!(backoff_delay_at(DEFAULT, 3, 0.5), TimeDelta::seconds(10));
        assert_eq!(backoff_delay_at(DEFAULT, 3, 1.0), TimeDelta::seconds(20));
        assert_eq!(
            backoff_delay_at(DEFAULT, 1, 0.123_456_7),
            TimeDelta::microseconds(617_284)
        );
    }

    #[test]
    fn seeded_rng_gives_reproducible_delays_within_bounds() {
        let draw = |seed| {
            let mut rng = StdRng::seed_from_u64(seed);
            (1..=12)
                .map(|a| backoff_delay(DEFAULT, a, &mut rng))
                .collect::<Vec<_>>()
        };
        let first = draw(42);
        assert_eq!(first, draw(42), "same seed, same delays");
        assert_ne!(first, draw(43), "different seed, different delays");
        for (i, delay) in first.iter().enumerate() {
            let attempt = i32::try_from(i).unwrap() + 1;
            let ceiling = TimeDelta::seconds(backoff_ceiling(DEFAULT, attempt));
            assert!(*delay >= TimeDelta::zero() && *delay < ceiling);
        }
    }

    #[test]
    fn jitter_is_full_not_partial() {
        // Full jitter spreads over the whole [0, ceiling) range: across many draws the
        // minimum is near zero and the mean near half the ceiling.
        let mut rng = StdRng::seed_from_u64(7);
        let draws: Vec<f64> = (0..10_000)
            .map(|_| backoff_delay(DEFAULT, 4, &mut rng).as_seconds_f64())
            .collect();
        let mean = draws.iter().sum::<f64>() / 10_000.0;
        let min = draws.iter().copied().fold(f64::INFINITY, f64::min);
        let max = draws.iter().copied().fold(0.0, f64::max);
        assert!((mean - 20.0).abs() < 0.5, "mean {mean}");
        assert!(min < 0.1, "min {min}");
        assert!(max > 39.9 && max < 40.0, "max {max}");
    }
}
