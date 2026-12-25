//! How `synck pull` merges an item both sides changed, without touching a
//! repository, so a client that keeps no checkout can merge the same way.
//!
//! A file changed on both sides in place is merged: text three-way, with
//! conflict markers where both changed the same lines; anything else, and a
//! Folio sheet or presentation, keeps the local version and writes the other
//! beside it as `<stem>.~theirs.<ext>`. Any other change on both sides, such
//! as a move or a delete against an edit, is a conflict and nothing is
//! written.

/// What to do with an item both sides changed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
    /// Merge the two versions of the file.
    Merge,
    /// Report it; write nothing.
    Conflict,
}

/// Decide for an item both sides changed. `base`, `theirs` and `mine` are its
/// path at the common base, in the incoming version and in the local one,
/// None where it is absent or deleted; `base` is None as well when both
/// sides added it. `file` says both versions are files.
pub fn decide(
    file: bool,
    base: Option<&str>,
    theirs: Option<&str>,
    mine: Option<&str>,
) -> Decision {
    match (theirs, mine) {
        (Some(theirs), Some(mine)) if file && theirs == mine && base.is_none_or(|b| b == mine) => {
            Decision::Merge
        }
        _ => Decision::Conflict,
    }
}

/// The lines that open and close a conflict in a merged text.
pub const CONFLICT_MARKERS: [&str; 2] = ["<<<<<<< ours", ">>>>>>> theirs"];

/// A three-way text merge.
#[derive(Debug, Eq, PartialEq)]
pub struct TextMerge {
    pub text: String,
    /// Both sides changed the same lines; `text` marks them.
    pub conflicted: bool,
}

/// Merge `mine` and `theirs`, both changed from `base`. Lines both changed
/// are kept from both, between `<<<<<<< ours`, `=======` and
/// `>>>>>>> theirs`.
pub fn merge_text(base: &str, mine: &str, theirs: &str) -> TextMerge {
    let mut options = diffy::MergeOptions::new();
    options.set_conflict_style(diffy::ConflictStyle::Merge);
    match options.merge(base, mine, theirs) {
        Ok(text) => TextMerge {
            text,
            conflicted: false,
        },
        Err(text) => TextMerge {
            text,
            conflicted: true,
        },
    }
}

/// The file at `path` as text to merge: UTF-8 without NUL. Folio sheets and
/// presentations are text whose lines depend on each other: a formula names
/// rows by number, so merging it with an inserted row changes its result
/// without a conflict.
pub fn text(path: &str, bytes: Vec<u8>) -> Option<String> {
    let extension = path.rsplit_once('.').map_or("", |(_, extension)| extension);
    if ["fsheet", "fslides"]
        .iter()
        .any(|kind| extension.eq_ignore_ascii_case(kind))
    {
        return None;
    }
    String::from_utf8(bytes)
        .ok()
        .filter(|text| !text.contains('\0'))
}

/// Whether a merged text still holds a conflict marker line.
pub fn has_conflict_markers(bytes: &[u8]) -> bool {
    String::from_utf8_lossy(bytes)
        .lines()
        .any(|line| CONFLICT_MARKERS.contains(&line))
}

/// Where the incoming version of a file that is not text goes beside it:
/// `<stem>.~theirs.<ext>`, or `~theirs-2` to `~theirs-100` when `taken`
/// says a name is in use. None when all are.
pub fn theirs_path(path: &str, mut taken: impl FnMut(&str) -> bool) -> Option<String> {
    let (folder, name) = match path.rsplit_once('/') {
        Some((folder, name)) => (Some(folder), name),
        None => (None, path),
    };
    let (stem, extension) = match name.rsplit_once('.') {
        Some((stem, extension)) if !stem.is_empty() => (stem, Some(extension)),
        _ => (name, None),
    };
    (1..=100).find_map(|number| {
        let tag = if number == 1 {
            "~theirs".to_string()
        } else {
            format!("~theirs-{number}")
        };
        let name = match extension {
            Some(extension) => format!("{stem}.{tag}.{extension}"),
            None => format!("{stem}.{tag}"),
        };
        let candidate = match folder {
            Some(folder) => format!("{folder}/{name}"),
            None => name,
        };
        (!taken(&candidate)).then_some(candidate)
    })
}
