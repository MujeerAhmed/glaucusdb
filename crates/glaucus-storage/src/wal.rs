use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;

use crate::error::Result;
use crate::types::{DataPoint, Tags};

// Record layout: [payload len u32][crc32 of payload u32][payload], all little-endian.
const HEADER: usize = 8;

pub struct Wal {
    file: File,
}

impl Wal {
    /// Opens the log and returns every point from intact records. A torn or
    /// corrupt tail (a crash mid-write) is cut off so later appends stay readable.
    pub fn open(path: &Path) -> Result<(Self, Vec<DataPoint>)> {
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;

        let mut points = Vec::new();
        let mut good = 0;
        while let Some(next) = read_record(&buf, good, &mut points) {
            good = next;
        }
        if good < buf.len() {
            file.set_len(good as u64)?;
            file.sync_all()?;
        }
        Ok((Self { file }, points))
    }

    pub fn append(&mut self, points: &[DataPoint], sync: bool) -> Result<()> {
        let mut payload = Vec::with_capacity(points.len() * 48);
        put_u32(&mut payload, points.len() as u32);
        for p in points {
            put_str(&mut payload, &p.metric);
            put_u32(&mut payload, p.tags.len() as u32);
            for (k, v) in &p.tags {
                put_str(&mut payload, k);
                put_str(&mut payload, v);
            }
            payload.extend_from_slice(&p.timestamp.to_le_bytes());
            payload.extend_from_slice(&p.value.to_le_bytes());
        }

        let mut record = Vec::with_capacity(HEADER + payload.len());
        put_u32(&mut record, payload.len() as u32);
        put_u32(&mut record, crc32fast::hash(&payload));
        record.extend_from_slice(&payload);
        self.file.write_all(&record)?;
        if sync {
            self.file.sync_data()?;
        }
        Ok(())
    }

    pub fn reset(&mut self) -> Result<()> {
        self.file.set_len(0)?;
        self.file.sync_all()?;
        Ok(())
    }
}

fn read_record(buf: &[u8], at: usize, out: &mut Vec<DataPoint>) -> Option<usize> {
    let mut header = Cursor { buf, pos: at };
    let len = header.u32()? as usize;
    let crc = header.u32()?;
    let payload = header.take(len)?;
    if crc32fast::hash(payload) != crc {
        return None;
    }

    let mut c = Cursor {
        buf: payload,
        pos: 0,
    };
    let count = c.u32()?;
    let mut decoded = Vec::new();
    for _ in 0..count {
        let metric = c.string()?;
        let mut tags = Tags::new();
        for _ in 0..c.u32()? {
            let k = c.string()?;
            let v = c.string()?;
            tags.insert(k, v);
        }
        let timestamp = i64::from_le_bytes(c.take(8)?.try_into().ok()?);
        let value = f64::from_le_bytes(c.take(8)?.try_into().ok()?);
        decoded.push(DataPoint {
            metric,
            tags,
            timestamp,
            value,
        });
    }
    out.append(&mut decoded);
    Some(header.pos)
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let slice = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn string(&mut self) -> Option<String> {
        let len = self.u32()? as usize;
        String::from_utf8(self.take(len)?.to_vec()).ok()
    }
}

fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn put_str(buf: &mut Vec<u8>, s: &str) {
    put_u32(buf, s.len() as u32);
    buf.extend_from_slice(s.as_bytes());
}
