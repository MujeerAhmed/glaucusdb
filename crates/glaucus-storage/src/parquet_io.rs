use std::collections::BTreeSet;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

use crate::error::{Error, Result};

pub struct Row<'a> {
    pub metric: &'a str,
    /// Tags as canonical JSON (keys sorted), so equal tag sets compare equal as strings.
    pub tags: &'a str,
    pub timestamp: i64,
    pub value: f64,
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("metric", DataType::Utf8, false),
        Field::new("tags", DataType::Utf8, false),
        Field::new("timestamp", DataType::Int64, false),
        Field::new("value", DataType::Float64, false),
    ]))
}

/// Rows must already be sorted by (metric, tags, timestamp).
pub fn write_file(path: &Path, rows: &[Row<'_>]) -> Result<()> {
    let schema = schema();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.metric))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.tags))),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.timestamp),
        )),
        Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.value))),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns)?;

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut writer = ArrowWriter::try_new(File::create(path)?, schema, Some(props))?;
    writer.write(&batch)?;
    writer.into_inner()?.sync_all()?;
    Ok(())
}

pub fn scan_file(
    path: &Path,
    metric: &str,
    start: i64,
    end: i64,
    mut on_row: impl FnMut(&str, i64, f64) -> Result<()>,
) -> Result<()> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
    check_schema(path, builder.schema())?;
    for batch in builder.build()? {
        let batch = batch?;
        let metrics = batch.column(0).as_string::<i32>();
        let tags = batch.column(1).as_string::<i32>();
        let timestamps = batch.column(2).as_primitive::<Int64Type>();
        let values = batch.column(3).as_primitive::<Float64Type>();
        for i in 0..batch.num_rows() {
            let ts = timestamps.value(i);
            if ts < start || ts > end || metrics.value(i) != metric {
                continue;
            }
            on_row(tags.value(i), ts, values.value(i))?;
        }
    }
    Ok(())
}

pub fn metric_names(path: &Path, out: &mut BTreeSet<String>) -> Result<()> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
    check_schema(path, builder.schema())?;
    let mask = ProjectionMask::leaves(builder.parquet_schema(), [0]);
    for batch in builder.with_projection(mask).build()? {
        let batch = batch?;
        let metrics = batch.column(0).as_string::<i32>();
        let mut last = None;
        for i in 0..batch.num_rows() {
            let name = metrics.value(i);
            if last != Some(name) {
                if !out.contains(name) {
                    out.insert(name.to_owned());
                }
                last = Some(name);
            }
        }
    }
    Ok(())
}

fn check_schema(path: &Path, found: &SchemaRef) -> Result<()> {
    let expected = schema();
    let same = found.fields().len() == expected.fields().len()
        && found
            .fields()
            .iter()
            .zip(expected.fields())
            .all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type());
    if same {
        Ok(())
    } else {
        Err(Error::Corrupt(format!(
            "{} does not have the GlaucusDB schema",
            path.display()
        )))
    }
}
