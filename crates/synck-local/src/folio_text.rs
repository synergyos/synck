//! The text of a Folio package (`.folio`), for `synck diff`.
//!
//! A folio is a ZIP of documents, sheets and presentations, each a UTF-8 file
//! listed in order in `info.json`, with `fields.json` for the values they
//! share and pictures under `assets/`. This writes every part under a line
//! with its name, then the fields, then one line per asset with its size and
//! SHA-256. Comments, saved results, the sources of answers and the earlier
//! version kept for tracked changes are left out, so a change only there has
//! no text difference.
//!
//! A package that breaks one of the rules read here has no text, and `diff`
//! reports it as a binary file.

use std::collections::BTreeMap;

use rawzip::ZipArchive;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::office_text::{MAX_INFLATED, entry_bytes};

#[derive(Deserialize)]
struct Info {
    #[serde(rename = "com.synergyos.folio")]
    folio: Contents,
}

#[derive(Deserialize)]
struct Contents {
    version: u64,
    parts: Vec<Part>,
}

#[derive(Deserialize)]
struct Part {
    file: String,
    name: Option<String>,
}

pub(crate) fn document_text(bytes: &[u8]) -> Option<String> {
    let archive = ZipArchive::from_slice(bytes).ok()?;
    let mut entries = BTreeMap::new();
    let mut budget = MAX_INFLATED;
    for entry in archive.entries() {
        let entry = entry.ok()?;
        let name = std::str::from_utf8(entry.file_path().as_bytes())
            .ok()?
            .to_string();
        if name.contains('/') && !name.starts_with("assets/") || name.ends_with('/') {
            continue;
        }
        let content = entry_bytes(&archive, &entry, &mut budget)?;
        if entries.insert(name, content).is_some() {
            return None;
        }
    }
    let info: Info = serde_json::from_slice(entries.get("info.json")?).ok()?;
    if info.folio.version != 1 {
        return None;
    }
    let mut out = String::new();
    for part in &info.folio.parts {
        let content = entries.get(&part.file)?;
        let (stem, kind) = part.file.rsplit_once('.').unwrap_or((&part.file, ""));
        let name = part
            .name
            .as_deref()
            .unwrap_or(stem)
            .replace(['\r', '\n'], " ");
        out.push_str(&format!("=== {name} ({}) ===\n", part.file));
        if matches!(kind, "fdoc" | "fsheet" | "fslides") {
            push_text(&mut out, content)?;
        } else {
            push_digest(&mut out, &part.file, content);
        }
    }
    out.push_str("=== fields.json ===\n");
    push_text(&mut out, entries.get("fields.json")?)?;
    out.push_str("=== assets ===\n");
    for (name, content) in &entries {
        if name.starts_with("assets/") {
            push_digest(&mut out, name, content);
        }
    }
    Some(out)
}

/// Whether `line` starts a part, the fields or the assets.
pub(crate) fn is_section(line: &str) -> bool {
    line.starts_with("=== ") && line.ends_with(" ===")
}

fn push_text(out: &mut String, content: &[u8]) -> Option<()> {
    out.push_str(std::str::from_utf8(content).ok()?);
    if !content.is_empty() && !content.ends_with(b"\n") {
        out.push('\n');
    }
    Some(())
}

fn push_digest(out: &mut String, name: &str, content: &[u8]) {
    let digest = hex::encode(Sha256::digest(content));
    out.push_str(&format!("{name} {} {digest}\n", content.len()));
}
