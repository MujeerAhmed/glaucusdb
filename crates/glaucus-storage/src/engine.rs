use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use crate::error::{Error, Result};
use crate::memtable::Memtable;
use crate::parquet_io::{self, Row};
use crate::types::{DataPoint, Tags};
use crate::wal::Wal;

/// Tag name -> accepted values. A series matches when it carries every listed
/// tag with one of the accepted values.
pub type TagFilter = BTreeMap<String, Vec<String>>;

/// Points per series, keyed by tag set, each sorted by timestamp.
pub type SeriesData = BTreeMap<Tags, BTreeMap<i64, f64>>;

#[derive(Debug, Clone)]
pub struct Config {
    pub dir: PathBuf,
    /// Width of one time partition in milliseconds.
    pub partition_ms: i64,
    /// Flush the memtable to Parquet once it holds this many points.
    pub flush_points: usize,
    /// fsync the write-ahead log on every write.
    pub sync_wal: bool,
}

impl Config {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            partition_ms: 24 * 60 * 60 * 1000,
            flush_points: 1_000_000,
            sync_wal: false,
        }
    }
}

pub struct Engine {
    cfg: Config,
    data_dir: PathBuf,
    inner: Mutex<Inner>,
}

struct Inner {
    wal: Wal,
    mem: Memtable,
    next_seq: u64,
    metrics: BTreeSet<String>,
}

impl Engine {
    pub fn open(cfg: Config) -> Result<Self> {
        if cfg.partition_ms <= 0 {
            return Err(Error::Config("partition width must be positive".into()));
        }
        let data_dir = cfg.dir.join("data");
        fs::create_dir_all(&data_dir)?;

        let mut next_seq = 0;
        let mut metrics = BTreeSet::new();
        for (_, dir) in list_windows(&data_dir)? {
            for entry in fs::read_dir(&dir)? {
                let path = entry?.path();
                if let Some(seq) = file_seq(&path) {
                    next_seq = next_seq.max(seq + 1);
                    parquet_io::metric_names(&path, &mut metrics)?;
                } else if path.extension().is_some_and(|e| e == "tmp") {
                    fs::remove_file(&path)?;
                }
            }
        }

        let (wal, replayed) = Wal::open(&cfg.dir.join("wal.log"))?;
        let mut mem = Memtable::default();
        for p in replayed {
            if !metrics.contains(&p.metric) {
                metrics.insert(p.metric.clone());
            }
            mem.insert(p);
        }

        Ok(Self {
            cfg,
            data_dir,
            inner: Mutex::new(Inner {
                wal,
                mem,
                next_seq,
                metrics,
            }),
        })
    }

    pub fn write(&self, points: Vec<DataPoint>) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        let mut guard = self.lock();
        let inner = &mut *guard;
        inner.wal.append(&points, self.cfg.sync_wal)?;
        for p in points {
            if !inner.metrics.contains(&p.metric) {
                inner.metrics.insert(p.metric.clone());
            }
            inner.mem.insert(p);
        }
        if inner.mem.len() >= self.cfg.flush_points {
            self.flush_locked(inner)?;
        }
        Ok(())
    }

    pub fn flush(&self) -> Result<()> {
        self.flush_locked(&mut self.lock())
    }

    /// Returns every point of `metric` in `[start, end]`. When the same series
    /// has several values for one timestamp, the most recently written wins.
    pub fn query(
        &self,
        metric: &str,
        start: i64,
        end: i64,
        filter: &TagFilter,
    ) -> Result<SeriesData> {
        let mut out = SeriesData::new();
        if start > end {
            return Ok(out);
        }

        // Files are immutable, so only the file list and the memtable slice
        // need to be captured under the lock.
        let (files, from_mem) = {
            let inner = self.lock();
            let mut from_mem = SeriesData::new();
            for (key, points) in inner.mem.series_for(metric) {
                if !matches(&key.tags, filter) {
                    continue;
                }
                let slice: BTreeMap<i64, f64> =
                    points.range(start..=end).map(|(&t, &v)| (t, v)).collect();
                if !slice.is_empty() {
                    from_mem.insert(key.tags.clone(), slice);
                }
            }
            (self.files_overlapping(start, end)?, from_mem)
        };

        for path in files {
            let mut current: Option<(String, Option<Tags>)> = None;
            let scanned = parquet_io::scan_file(&path, metric, start, end, |encoded, ts, value| {
                if current.as_ref().map(|c| c.0.as_str()) != Some(encoded) {
                    let tags: Tags = serde_json::from_str(encoded).map_err(|e| {
                        Error::Corrupt(format!("bad tags in {}: {e}", path.display()))
                    })?;
                    let keep = matches(&tags, filter);
                    current = Some((encoded.to_owned(), keep.then_some(tags)));
                }
                if let Some((_, Some(tags))) = &current {
                    match out.get_mut(tags) {
                        Some(points) => {
                            points.insert(ts, value);
                        }
                        None => {
                            out.insert(tags.clone(), BTreeMap::from([(ts, value)]));
                        }
                    }
                }
                Ok(())
            });
            match scanned {
                // Retention removed the file after it was listed.
                Err(Error::Io(e)) if e.kind() == ErrorKind::NotFound => {}
                other => other?,
            }
        }

        for (tags, points) in from_mem {
            out.entry(tags).or_default().extend(points);
        }
        Ok(out)
    }

    pub fn metric_names(&self) -> Vec<String> {
        self.lock().metrics.iter().cloned().collect()
    }

    /// Deletes every partition that ends at or before `cutoff`. Returns how many were removed.
    pub fn drop_before(&self, cutoff: i64) -> Result<usize> {
        let _guard = self.lock();
        let mut dropped = 0;
        for (window, dir) in list_windows(&self.data_dir)? {
            if window.saturating_add(self.cfg.partition_ms) <= cutoff {
                fs::remove_dir_all(&dir)?;
                dropped += 1;
            }
        }
        Ok(dropped)
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn flush_locked(&self, inner: &mut Inner) -> Result<()> {
        if inner.mem.is_empty() {
            return Ok(());
        }
        let seq = inner.next_seq;
        {
            let encoded: Vec<String> = inner
                .mem
                .iter()
                .map(|(key, _)| serde_json::to_string(&key.tags).expect("string map serializes"))
                .collect();
            let mut windows: BTreeMap<i64, Vec<Row<'_>>> = BTreeMap::new();
            for ((key, points), tags) in inner.mem.iter().zip(&encoded) {
                for (&timestamp, &value) in points {
                    windows
                        .entry(self.window(timestamp))
                        .or_default()
                        .push(Row {
                            metric: &key.metric,
                            tags,
                            timestamp,
                            value,
                        });
                }
            }
            for (window, rows) in &windows {
                let dir = self.data_dir.join(window.to_string());
                fs::create_dir_all(&dir)?;
                let tmp = dir.join(format!("{seq:020}.tmp"));
                parquet_io::write_file(&tmp, rows)?;
                fs::rename(&tmp, dir.join(format!("{seq:020}.parquet")))?;
                File::open(&dir)?.sync_all()?;
            }
        }
        inner.next_seq += 1;
        // A crash before this point replays the log into a second file with the
        // same points, which reads back identically.
        inner.wal.reset()?;
        inner.mem = Memtable::default();
        Ok(())
    }

    fn window(&self, timestamp: i64) -> i64 {
        timestamp.div_euclid(self.cfg.partition_ms) * self.cfg.partition_ms
    }

    fn files_overlapping(&self, start: i64, end: i64) -> Result<Vec<PathBuf>> {
        let mut files = Vec::new();
        for (window, dir) in list_windows(&self.data_dir)? {
            if window > end || window.saturating_add(self.cfg.partition_ms) <= start {
                continue;
            }
            for entry in fs::read_dir(&dir)? {
                let path = entry?.path();
                if let Some(seq) = file_seq(&path) {
                    files.push((seq, path));
                }
            }
        }
        // Oldest first, so later writes overwrite earlier ones while merging.
        files.sort();
        Ok(files.into_iter().map(|(_, path)| path).collect())
    }
}

fn matches(tags: &Tags, filter: &TagFilter) -> bool {
    filter
        .iter()
        .all(|(name, accepted)| tags.get(name).is_some_and(|v| accepted.contains(v)))
}

fn list_windows(data_dir: &Path) -> Result<Vec<(i64, PathBuf)>> {
    let mut windows = Vec::new();
    for entry in fs::read_dir(data_dir)? {
        let path = entry?.path();
        let window = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.parse::<i64>().ok());
        if let Some(window) = window {
            if path.is_dir() {
                windows.push((window, path));
            }
        }
    }
    windows.sort();
    Ok(windows)
}

fn file_seq(path: &Path) -> Option<u64> {
    if path.extension()? != "parquet" {
        return None;
    }
    path.file_stem()?.to_str()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::Write;

    use super::*;

    const HOUR: i64 = 60 * 60 * 1000;

    fn point(metric: &str, host: &str, timestamp: i64, value: f64) -> DataPoint {
        DataPoint {
            metric: metric.into(),
            tags: Tags::from([("host".to_owned(), host.to_owned())]),
            timestamp,
            value,
        }
    }

    fn config(dir: &Path) -> Config {
        Config {
            partition_ms: HOUR,
            ..Config::new(dir)
        }
    }

    fn values(data: &SeriesData, host: &str) -> Vec<(i64, f64)> {
        let tags = Tags::from([("host".to_owned(), host.to_owned())]);
        data.get(&tags)
            .map(|points| points.iter().map(|(&t, &v)| (t, v)).collect())
            .unwrap_or_default()
    }

    #[test]
    fn reads_across_memtable_and_files() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(config(dir.path())).unwrap();
        engine
            .write(vec![
                point("cpu", "a", 10, 1.0),
                point("cpu", "a", HOUR + 10, 2.0),
                point("cpu", "b", 20, 5.0),
                point("mem", "a", 10, 9.0),
            ])
            .unwrap();
        engine.flush().unwrap();
        engine.write(vec![point("cpu", "a", 30, 3.0)]).unwrap();

        let all = engine.query("cpu", 0, 2 * HOUR, &TagFilter::new()).unwrap();
        assert_eq!(
            values(&all, "a"),
            vec![(10, 1.0), (30, 3.0), (HOUR + 10, 2.0)]
        );
        assert_eq!(values(&all, "b"), vec![(20, 5.0)]);

        let filter = TagFilter::from([("host".to_owned(), vec!["b".to_owned()])]);
        let only_b = engine.query("cpu", 0, 2 * HOUR, &filter).unwrap();
        assert_eq!(only_b.len(), 1);

        let narrow = engine.query("cpu", 15, 40, &TagFilter::new()).unwrap();
        assert_eq!(values(&narrow, "a"), vec![(30, 3.0)]);
        assert_eq!(engine.metric_names(), vec!["cpu", "mem"]);
    }

    #[test]
    fn latest_write_wins_for_the_same_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(config(dir.path())).unwrap();
        engine.write(vec![point("cpu", "a", 10, 1.0)]).unwrap();
        engine.flush().unwrap();
        engine.write(vec![point("cpu", "a", 10, 2.0)]).unwrap();
        engine.flush().unwrap();
        engine.write(vec![point("cpu", "a", 10, 3.0)]).unwrap();

        let data = engine.query("cpu", 0, HOUR, &TagFilter::new()).unwrap();
        assert_eq!(values(&data, "a"), vec![(10, 3.0)]);
    }

    #[test]
    fn recovers_unflushed_writes_and_ignores_a_torn_log_tail() {
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = Engine::open(config(dir.path())).unwrap();
            engine.write(vec![point("cpu", "a", 10, 1.0)]).unwrap();
            engine.flush().unwrap();
            engine.write(vec![point("cpu", "a", 20, 2.0)]).unwrap();
        }
        OpenOptions::new()
            .append(true)
            .open(dir.path().join("wal.log"))
            .unwrap()
            .write_all(&[7, 0, 0, 0, 1, 2])
            .unwrap();

        let engine = Engine::open(config(dir.path())).unwrap();
        let data = engine.query("cpu", 0, HOUR, &TagFilter::new()).unwrap();
        assert_eq!(values(&data, "a"), vec![(10, 1.0), (20, 2.0)]);
        assert_eq!(engine.metric_names(), vec!["cpu"]);

        engine.write(vec![point("cpu", "a", 30, 3.0)]).unwrap();
        drop(engine);
        let engine = Engine::open(config(dir.path())).unwrap();
        let data = engine.query("cpu", 0, HOUR, &TagFilter::new()).unwrap();
        assert_eq!(values(&data, "a"), vec![(10, 1.0), (20, 2.0), (30, 3.0)]);
    }

    #[test]
    fn flushes_when_the_memtable_is_full() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(Config {
            flush_points: 2,
            ..config(dir.path())
        })
        .unwrap();
        engine
            .write(vec![point("cpu", "a", 10, 1.0), point("cpu", "a", 20, 2.0)])
            .unwrap();
        assert!(dir
            .path()
            .join("data/0/00000000000000000000.parquet")
            .exists());
        assert_eq!(fs::metadata(dir.path().join("wal.log")).unwrap().len(), 0);
    }

    #[test]
    fn retention_drops_whole_partitions() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(config(dir.path())).unwrap();
        engine
            .write(vec![
                point("cpu", "a", 10, 1.0),
                point("cpu", "a", HOUR + 10, 2.0),
                point("cpu", "a", -10, 0.5),
            ])
            .unwrap();
        engine.flush().unwrap();

        assert_eq!(engine.drop_before(HOUR).unwrap(), 2);
        let data = engine
            .query("cpu", -HOUR, 2 * HOUR, &TagFilter::new())
            .unwrap();
        assert_eq!(values(&data, "a"), vec![(HOUR + 10, 2.0)]);
    }
}
