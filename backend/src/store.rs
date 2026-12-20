//! A Parquet copy of the client accounts, kept next to the database and rewritten after every change.
//! Keys, PINs and proxy addresses stay encrypted in it, exactly as in the database.
//! If the database is new or lost, the accounts are read back from this file.
use anyhow::{Context, Result};
use parquet::{data_type::{BoolType, ByteArray, ByteArrayType, DoubleType, Int64Type}, file::{properties::WriterProperties,
    reader::{FileReader, SerializedFileReader}, writer::SerializedFileWriter}, record::RowAccessor, schema::parser::parse_message_type};
use std::{fs, path::Path, sync::Arc};

/// One account as stored: `proxy_url` and `creds` are the encrypted text.
#[derive(Clone, Debug, PartialEq)]
pub struct Saved {
    pub id: i64,
    pub name: String,
    pub broker: String,
    pub client_id: String,
    pub multiplier: f64,
    pub enabled: bool,
    pub static_ip: String,
    pub family_group: String,
    pub proxy_url: String,
    pub creds: String,
}

const SCHEMA: &str = "message account {
    required int64 id; required binary name (UTF8); required binary broker (UTF8); required binary client_id (UTF8);
    required double multiplier; required boolean enabled; required binary static_ip (UTF8); required binary family_group (UTF8);
    required binary proxy_url_encrypted (UTF8); required binary credentials_encrypted (UTF8);
}";

/// Writes beside the old file and then swaps, so a crash never leaves half a file.
pub fn write(path: &Path, rows: &[Saved]) -> Result<()> {
    let part = path.with_extension("parquet.part");
    let schema = Arc::new(parse_message_type(SCHEMA)?);
    let mut writer = SerializedFileWriter::new(fs::File::create(&part)?, schema, Arc::new(WriterProperties::builder().build()))?;
    let mut group = writer.next_row_group()?;
    let mut column = 0;
    while let Some(mut c) = group.next_column()? {
        let text = |f: fn(&Saved) -> &str| rows.iter().map(|r| ByteArray::from(f(r))).collect::<Vec<_>>();
        match column {
            0 => { c.typed::<Int64Type>().write_batch(&rows.iter().map(|r| r.id).collect::<Vec<_>>(), None, None)?; }
            4 => { c.typed::<DoubleType>().write_batch(&rows.iter().map(|r| r.multiplier).collect::<Vec<_>>(), None, None)?; }
            5 => { c.typed::<BoolType>().write_batch(&rows.iter().map(|r| r.enabled).collect::<Vec<_>>(), None, None)?; }
            n => {
                let values = match n {
                    1 => text(|r| &r.name), 2 => text(|r| &r.broker), 3 => text(|r| &r.client_id), 6 => text(|r| &r.static_ip),
                    7 => text(|r| &r.family_group), 8 => text(|r| &r.proxy_url), _ => text(|r| &r.creds),
                };
                c.typed::<ByteArrayType>().write_batch(&values, None, None)?;
            }
        }
        c.close()?;
        column += 1;
    }
    group.close()?;
    writer.close()?;
    fs::rename(&part, path).context("could not replace the accounts file")?;
    Ok(())
}

pub fn read(path: &Path) -> Result<Vec<Saved>> {
    let reader = SerializedFileReader::new(fs::File::open(path)?)?;
    let mut out = Vec::new();
    for row in reader.get_row_iter(None)?.collect::<Vec<_>>() {
        let row = row?;
        let text = |n: usize| row.get_string(n).cloned();
        out.push(Saved { id: row.get_long(0)?, name: text(1)?, broker: text(2)?, client_id: text(3)?, multiplier: row.get_double(4)?,
            enabled: row.get_bool(5)?, static_ip: text(6)?, family_group: text(7)?, proxy_url: text(8)?, creds: text(9)? });
    }
    Ok(out)
}
