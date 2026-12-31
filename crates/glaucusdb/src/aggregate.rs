#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Kind {
    Avg,
    Sum,
    Min,
    Max,
    Count,
    First,
    Last,
}

impl Kind {
    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "avg" => Self::Avg,
            "sum" => Self::Sum,
            "min" => Self::Min,
            "max" => Self::Max,
            "count" => Self::Count,
            "first" => Self::First,
            "last" => Self::Last,
            _ => return None,
        })
    }

    fn apply(self, values: &[f64]) -> f64 {
        match self {
            Self::Avg => values.iter().sum::<f64>() / values.len() as f64,
            Self::Sum => values.iter().sum(),
            Self::Min => values.iter().copied().fold(f64::INFINITY, f64::min),
            Self::Max => values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
            Self::Count => values.len() as f64,
            Self::First => values[0],
            Self::Last => values[values.len() - 1],
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Aggregator {
    pub kind: Kind,
    pub sampling_ms: i64,
    /// Align buckets to multiples of the sampling width instead of the query start.
    pub align_sampling: bool,
    /// Stamp each bucket with its start time instead of its first point's time.
    pub align_start_time: bool,
}

/// `points` must be sorted by timestamp.
pub fn aggregate(points: &[(i64, f64)], agg: &Aggregator, query_start: i64) -> Vec<(i64, f64)> {
    let origin = if agg.align_sampling { 0 } else { query_start };
    let bucket_of = |ts: i64| (ts - origin).div_euclid(agg.sampling_ms);

    let mut out = Vec::new();
    let mut values = Vec::new();
    let mut i = 0;
    while i < points.len() {
        let bucket = bucket_of(points[i].0);
        let first_ts = points[i].0;
        values.clear();
        while i < points.len() && bucket_of(points[i].0) == bucket {
            values.push(points[i].1);
            i += 1;
        }
        let ts = if agg.align_start_time {
            origin + bucket * agg.sampling_ms
        } else {
            first_ts
        };
        out.push((ts, agg.kind.apply(&values)));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agg(kind: Kind, sampling_ms: i64) -> Aggregator {
        Aggregator {
            kind,
            sampling_ms,
            align_sampling: false,
            align_start_time: false,
        }
    }

    const POINTS: [(i64, f64); 5] = [(105, 1.0), (110, 3.0), (119, 5.0), (125, 10.0), (141, 4.0)];

    #[test]
    fn buckets_start_at_the_query_start() {
        assert_eq!(
            aggregate(&POINTS, &agg(Kind::Sum, 10), 105),
            vec![(105, 4.0), (119, 5.0), (125, 10.0), (141, 4.0)]
        );
    }

    #[test]
    fn alignment_options_change_buckets_and_timestamps() {
        let aligned = Aggregator {
            align_sampling: true,
            align_start_time: true,
            ..agg(Kind::Avg, 10)
        };
        assert_eq!(
            aggregate(&POINTS, &aligned, 105),
            vec![(100, 1.0), (110, 4.0), (120, 10.0), (140, 4.0)]
        );
    }

    #[test]
    fn every_kind_reduces_a_bucket() {
        let reduce = |kind| aggregate(&POINTS, &agg(kind, 1000), 0)[0].1;
        assert_eq!(reduce(Kind::Avg), 4.6);
        assert_eq!(reduce(Kind::Sum), 23.0);
        assert_eq!(reduce(Kind::Min), 1.0);
        assert_eq!(reduce(Kind::Max), 10.0);
        assert_eq!(reduce(Kind::Count), 5.0);
        assert_eq!(reduce(Kind::First), 1.0);
        assert_eq!(reduce(Kind::Last), 4.0);
    }
}
