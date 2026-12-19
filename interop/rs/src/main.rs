use std::env;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use arrow::array::{
    Array, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch,
    StringArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use orc_rust::arrow_writer::ArrowWriterBuilder;
use orc_rust::compression::CompressionType;
use orc_rust::ArrowReaderBuilder;
use serde_json::{json, Value};

fn json_semantic_eq(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Number(a), Value::Number(b)) => {
            if a == b {
                return true;
            }
            if let (Some(ai), Some(bi)) = (a.as_i64(), b.as_i64()) {
                return ai == bi;
            }
            if let (Some(au), Some(bu)) = (a.as_u64(), b.as_u64()) {
                return au == bu;
            }
            if let (Some(af), Some(bf)) = (a.as_f64(), b.as_f64()) {
                if af == bf {
                    return true;
                }
                let diff = (af - bf).abs();
                let scale = af.abs().max(bf.abs()).max(1.0);
                return diff <= 1e-12 * scale;
            }
            false
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| json_semantic_eq(x, y))
        }
        (Value::Object(a), Value::Object(b)) => {
            if a.len() != b.len() {
                return false;
            }
            a.iter()
                .all(|(k, v)| b.get(k).is_some_and(|bv| json_semantic_eq(v, bv)))
        }
        _ => false,
    }
}

fn orc_cell_to_json(arr: &dyn Array, row: usize) -> Value {
    if arr.is_null(row) {
        return Value::Null;
    }
    match arr.data_type() {
        DataType::Boolean => json!(arr.as_any().downcast_ref::<BooleanArray>().unwrap().value(row)),
        DataType::Int8 => json!(arr.as_any().downcast_ref::<Int8Array>().unwrap().value(row)),
        DataType::Int16 => json!(arr.as_any().downcast_ref::<Int16Array>().unwrap().value(row)),
        DataType::Int32 => json!(arr.as_any().downcast_ref::<Int32Array>().unwrap().value(row)),
        DataType::Int64 => json!(arr.as_any().downcast_ref::<Int64Array>().unwrap().value(row)),
        DataType::Float32 => json!(arr.as_any().downcast_ref::<Float32Array>().unwrap().value(row)),
        DataType::Float64 => json!(arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row)),
        DataType::Utf8 => json!(arr.as_any().downcast_ref::<StringArray>().unwrap().value(row)),
        DataType::LargeUtf8 => json!(arr
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .unwrap()
            .value(row)),
        DataType::Binary => {
            let b = arr.as_any().downcast_ref::<BinaryArray>().unwrap().value(row);
            json!(b.iter().map(|x| format!("{x:02x}")).collect::<String>())
        }
        DataType::LargeBinary => {
            let b = arr
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(row);
            json!(b.iter().map(|x| format!("{x:02x}")).collect::<String>())
        }
        DataType::Date32 => json!(arr.as_any().downcast_ref::<Date32Array>().unwrap().value(row)),
        DataType::Timestamp(TimeUnit::Second, _) => json!(arr
            .as_any()
            .downcast_ref::<TimestampSecondArray>()
            .unwrap()
            .value(row)),
        DataType::Timestamp(TimeUnit::Millisecond, _) => json!(arr
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap()
            .value(row)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => json!(arr
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(row)),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => json!(arr
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap()
            .value(row)),
        other => json!(format!("<{other:?}>")),
    }
}

fn build_orc_batch(num_rows: usize) -> Result<(RecordBatch, Vec<Value>)> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("category", DataType::Int32, true),
        Field::new("amount", DataType::Float64, true),
        Field::new("active", DataType::Boolean, true),
        Field::new("label", DataType::Utf8, true),
    ]));

    let mut ids = Vec::with_capacity(num_rows);
    let mut cats = Vec::with_capacity(num_rows);
    let mut amounts = Vec::with_capacity(num_rows);
    let mut actives = Vec::with_capacity(num_rows);
    let mut labels = Vec::with_capacity(num_rows);
    let mut expected = Vec::with_capacity(num_rows);

    for i in 0..num_rows {
        let id = i as i64;
        let cat = if i % 7 == 0 {
            None
        } else {
            Some((i % 16) as i32)
        };
        let amt = if i % 5 == 0 {
            None
        } else {
            Some(((i % 1000) as f64) * 0.5 + 1.25)
        };
        let act = if i % 11 == 0 { None } else { Some(i % 2 == 0) };
        let lbl = if i % 9 == 0 {
            None
        } else {
            Some(format!("region_{:02}_item_{:05}", i % 8, i))
        };

        ids.push(id);
        cats.push(cat);
        amounts.push(amt);
        actives.push(act);
        labels.push(lbl.clone());

        expected.push(json!({
            "id": id,
            "category": cat,
            "amount": amt,
            "active": act,
            "label": lbl
        }));
    }

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int32Array::from(cats)),
            Arc::new(Float64Array::from(amounts)),
            Arc::new(BooleanArray::from(actives)),
            Arc::new(StringArray::from(labels)),
        ],
    )?;
    Ok((batch, expected))
}

fn write_rust_orc_file(
    path: &Path,
    batch: &RecordBatch,
    compression: Option<CompressionType>,
) -> Result<()> {
    let file = File::create(path).with_context(|| format!("creating {}", path.display()))?;
    let mut builder = ArrowWriterBuilder::new(file, batch.schema());
    if let Some(comp) = compression {
        builder = builder.with_compression(comp);
    }
    let mut writer = builder
        .try_build()
        .map_err(|e| anyhow!("orc-rust ArrowWriterBuilder::try_build failed: {e}"))?;
    writer
        .write(batch)
        .map_err(|e| anyhow!("orc-rust writer.write failed: {e}"))?;
    writer
        .close()
        .map_err(|e| anyhow!("orc-rust writer.close failed: {e}"))?;
    Ok(())
}

fn write_rust_orc_multistripe(
    path: &Path,
    batch: &RecordBatch,
    compression: Option<CompressionType>,
    rows_per_stripe: usize,
) -> Result<()> {
    let file = File::create(path).with_context(|| format!("creating {}", path.display()))?;
    let mut builder = ArrowWriterBuilder::new(file, batch.schema());
    if let Some(comp) = compression {
        builder = builder.with_compression(comp);
    }
    let mut writer = builder
        .try_build()
        .map_err(|e| anyhow!("orc-rust ArrowWriterBuilder::try_build failed: {e}"))?;
    let total = batch.num_rows();
    let mut offset = 0usize;
    while offset < total {
        let len = rows_per_stripe.min(total - offset);
        let slice = batch.slice(offset, len);
        writer
            .write(&slice)
            .map_err(|e| anyhow!("orc-rust writer.write slice failed: {e}"))?;
        offset += len;
        if offset < total {
            writer
                .flush_stripe()
                .map_err(|e| anyhow!("orc-rust writer.flush_stripe failed: {e}"))?;
        }
    }
    writer
        .close()
        .map_err(|e| anyhow!("orc-rust writer.close failed: {e}"))?;
    Ok(())
}

fn verify_orc_file(path: &Path) -> Result<Value> {
    let fname = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("unknown");
    let file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let builder = ArrowReaderBuilder::try_new(file)
        .map_err(|e| anyhow!("{fname}: orc_rust ArrowReaderBuilder::try_new failed: {e}"))?;
    let meta = builder.file_metadata();
    let expected_total_rows = meta.number_of_rows();
    let num_stripes = meta.stripe_metadatas().len();
    let compression = meta
        .compression()
        .map(|c| c.to_string())
        .unwrap_or_else(|| "NONE".to_string());
    let schema = builder.schema();
    let col_specs: Vec<Value> = schema
        .fields()
        .iter()
        .map(|f| json!({"name": f.name(), "type": format!("{:?}", f.data_type())}))
        .collect();

    let reader = builder.build();
    let mut total_rows = 0usize;
    let mut null_counts = vec![0usize; schema.fields().len()];
    let mut decoded_rows: Vec<Value> = Vec::new();

    for batch_res in reader {
        let batch = batch_res.map_err(|e| anyhow!("{fname}: batch decode error: {e}"))?;
        let n = batch.num_rows();
        total_rows += n;
        for c in 0..batch.num_columns() {
            null_counts[c] += batch.column(c).null_count();
        }
        for r in 0..n {
            let mut obj = serde_json::Map::new();
            for (c, f) in schema.fields().iter().enumerate() {
                obj.insert(
                    f.name().clone(),
                    orc_cell_to_json(batch.column(c).as_ref(), r),
                );
            }
            decoded_rows.push(Value::Object(obj));
        }
    }

    if total_rows as u64 != expected_total_rows {
        bail!(
            "{fname}: decoded row count {total_rows} != footer number_of_rows {expected_total_rows}"
        );
    }
    if (fname == "crystal_multistripe.orc" || fname == "rust_multistripe.orc") && num_stripes < 2 {
        bail!("{fname}: expected >= 2 stripes for multistripe ORC, got {num_stripes}");
    }

    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let expected_path = path.with_file_name(format!("{stem}.expected.json"));
    let mut sidecar_checked = false;
    if expected_path.exists() {
        let exp_val: Value = serde_json::from_str(&fs::read_to_string(&expected_path)?)?;
        if let Some(exp_rows) = exp_val.as_array() {
            if exp_rows.len() != total_rows {
                bail!(
                    "{fname}: sidecar row count mismatch (expected {}, got {total_rows})",
                    exp_rows.len()
                );
            }
            for (i, (act, exp)) in decoded_rows.iter().zip(exp_rows.iter()).enumerate() {
                if !json_semantic_eq(act, exp) {
                    bail!(
                        "{fname}: row {i} mismatch vs sidecar:\n  expected: {exp}\n  actual:   {act}"
                    );
                }
            }
            sidecar_checked = true;
        }
    }

    Ok(json!({
        "file": fname,
        "ok": true,
        "rows": total_rows,
        "stripes": num_stripes,
        "compression": compression,
        "columns": col_specs,
        "null_counts": null_counts,
        "sidecar_checked": sidecar_checked
    }))
}

fn run_validate_orc(crystal_dir: &Path, rust_out_dir: &Path) -> Result<()> {
    fs::create_dir_all(rust_out_dir)
        .with_context(|| format!("creating {}", rust_out_dir.display()))?;

    let row_count = 500;
    let (batch, expected) = build_orc_batch(row_count)?;
    write_rust_orc_file(&rust_out_dir.join("rust_none.orc"), &batch, None)?;
    write_rust_orc_file(
        &rust_out_dir.join("rust_zlib.orc"),
        &batch,
        Some(CompressionType::Zlib),
    )?;
    write_rust_orc_file(
        &rust_out_dir.join("rust_snappy.orc"),
        &batch,
        Some(CompressionType::Snappy),
    )?;
    write_rust_orc_multistripe(
        &rust_out_dir.join("rust_multistripe.orc"),
        &batch,
        Some(CompressionType::Zlib),
        125,
    )?;
    fs::write(
        rust_out_dir.join("rust_expected.json"),
        serde_json::to_string_pretty(&expected)?,
    )?;

    for fname in [
        "rust_none.orc",
        "rust_zlib.orc",
        "rust_snappy.orc",
        "rust_multistripe.orc",
    ] {
        verify_orc_file(&rust_out_dir.join(fname))
            .with_context(|| format!("self-check {fname}"))?;
    }

    let expected_crystal_files = [
        "crystal_none.orc",
        "crystal_zlib.orc",
        "crystal_snappy.orc",
        "crystal_multistripe.orc",
    ];
    let mut verified = Vec::new();
    let mut failures = Vec::new();

    if crystal_dir != Path::new("-") && crystal_dir.exists() {
        let mut orc_paths: Vec<_> = fs::read_dir(crystal_dir)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("orc"))
            .collect();
        orc_paths.sort();

        for name in &expected_crystal_files {
            let p = crystal_dir.join(name);
            if !p.exists() && !orc_paths.is_empty() {
                failures.push(format!("missing expected Crystal ORC file: {name}"));
            }
        }

        for path in orc_paths {
            match verify_orc_file(&path) {
                Ok(info) => verified.push(info),
                Err(e) => failures.push(format!("{e:#}")),
            }
        }
    }

    let report = json!({
        "command": "validate-orc",
        "status": if failures.is_empty() { "ok" } else { "failed" },
        "crystal_verified": verified.len(),
        "crystal_files": verified,
        "rust_written": ["rust_none.orc", "rust_zlib.orc", "rust_snappy.orc", "rust_multistripe.orc"],
        "rust_rows": row_count,
        "failures": failures,
    });
    println!("{}", serde_json::to_string_pretty(&report)?);

    if !failures.is_empty() {
        bail!(
            "validate-orc failed with {} error(s): {}",
            failures.len(),
            failures.join("; ")
        );
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        bail!("usage: orc_interop_rs <crystal_dir> <rust_out_dir>");
    }
    run_validate_orc(&PathBuf::from(&args[1]), &PathBuf::from(&args[2]))
}
