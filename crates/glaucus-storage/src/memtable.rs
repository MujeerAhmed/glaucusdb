use std::collections::BTreeMap;

use crate::types::{DataPoint, SeriesKey, Tags};

#[derive(Default)]
pub struct Memtable {
    series: BTreeMap<SeriesKey, BTreeMap<i64, f64>>,
    points: usize,
}

impl Memtable {
    pub fn insert(&mut self, p: DataPoint) {
        let key = SeriesKey {
            metric: p.metric,
            tags: p.tags,
        };
        let replaced = self
            .series
            .entry(key)
            .or_default()
            .insert(p.timestamp, p.value);
        if replaced.is_none() {
            self.points += 1;
        }
    }

    pub fn len(&self) -> usize {
        self.points
    }

    pub fn is_empty(&self) -> bool {
        self.points == 0
    }

    pub fn iter(&self) -> impl Iterator<Item = (&SeriesKey, &BTreeMap<i64, f64>)> {
        self.series.iter()
    }

    pub fn series_for<'a>(
        &'a self,
        metric: &'a str,
    ) -> impl Iterator<Item = (&'a SeriesKey, &'a BTreeMap<i64, f64>)> {
        // An empty tag map sorts before every other tag map for the same metric.
        let from = SeriesKey {
            metric: metric.to_owned(),
            tags: Tags::new(),
        };
        self.series
            .range(from..)
            .take_while(move |(k, _)| k.metric == metric)
    }
}
