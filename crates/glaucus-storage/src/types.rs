use std::collections::BTreeMap;

pub type Tags = BTreeMap<String, String>;

/// A single numeric sample. Timestamps are milliseconds since the Unix epoch.
#[derive(Debug, Clone, PartialEq)]
pub struct DataPoint {
    pub metric: String,
    pub tags: Tags,
    pub timestamp: i64,
    pub value: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SeriesKey {
    pub metric: String,
    pub tags: Tags,
}
