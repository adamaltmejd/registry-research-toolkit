//! Text cleaning: provider texts are cleaned before anything is stored
//! (`crates/DESIGN.md`, "Text cleaning"). The list is a private input, so no refusal here
//! quotes it.
//!
//! An array of `[[clean]]` tables, each a `text` and its `replacement`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use reg_frame::{Frame, Record, RowText, ValueSet};
use serde::Deserialize;

use crate::curation::Lines;
use crate::{ReadError, error};

/// Drops each quality note of `frames` that is a `listed` text as a whole.
///
/// # Errors
/// A listed text that is no frame's quality note.
pub fn drop_quality_notes<'a>(
    frames: impl Iterator<Item = &'a mut Frame>,
    listed: &[String],
) -> Result<(), ReadError> {
    let listed: BTreeSet<&str> = listed.iter().map(String::as_str).collect();
    let mut unused = listed.clone();
    for frame in frames {
        let mut changed = false;
        for record in &mut frame.records {
            let Record::Occurrence(o) = record else {
                continue;
            };
            if let Some(note) = o
                .quality_note
                .take_if(|note| listed.contains(note.as_str()))
            {
                unused.remove(note.as_str());
                changed = true;
            }
        }
        if changed {
            *frame = Frame::new(std::mem::take(&mut frame.records));
        }
    }
    if unused.is_empty() {
        return Ok(());
    }
    // Unlike the cleaning list, these are published texts, so the refusal quotes them.
    Err(error(
        "inputs.toml",
        format!(
            "quality-note-drop-unused: no input states the quality note {unused:?}; update or \
             remove the entry in drop_quality_notes"
        ),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default)]
    clean: Vec<toml::Spanned<Entry>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    text: String,
    replacement: String,
}

pub struct Cleaning {
    path: String,
    /// Each listed text's replacement and line.
    entries: BTreeMap<String, (String, usize)>,
}

impl Cleaning {
    /// # Errors
    /// An unreadable or invalid file, a blank or unchanged replacement, or a text listed
    /// twice.
    pub fn load(root: &Path, path: &str) -> Result<Self, ReadError> {
        let text =
            std::fs::read_to_string(root.join(path)).map_err(|e| error(path, e.to_string()))?;
        let lines = Lines::new(&text);
        let at = |offset| format!("{path}:{}", lines.at(offset));
        // The parser's message can quote a value, so it is dropped.
        let file: File = toml::from_str(&text).map_err(|e: toml::de::Error| {
            error(
                &at(e.span().map_or(0, |s| s.start)),
                "cleaning-list: expected [[clean]] tables of `text` and `replacement` strings",
            )
        })?;
        let mut entries = BTreeMap::new();
        for raw in file.clean {
            let start = raw.span().start;
            let Entry { text, replacement } = raw.into_inner();
            if text.trim().is_empty() || replacement.trim().is_empty() || text == replacement {
                return Err(error(
                    &at(start),
                    "cleaning-list: the text and its replacement must be nonblank and differ",
                ));
            }
            if entries
                .insert(text, (replacement, lines.at(start)))
                .is_some()
            {
                return Err(error(&at(start), "cleaning-list: a text is listed twice"));
            }
        }
        Ok(Self {
            path: path.to_owned(),
            entries,
        })
    }

    /// Replaces each definition, operational definition, quality note and value label of `frame`, each
    /// label of an occurrence that names no column and each label that loses a column-year's
    /// disagreement, that is a listed text as a whole,
    /// adding the matching entries' lines to `used`. A value set whose labels change takes
    /// the address of its new content.
    pub fn apply(&self, frame: &mut Frame, used: &mut BTreeSet<usize>) {
        let mut changed = false;
        let mut swap = |field: &mut Option<String>| {
            let Some(text) = field else { return false };
            let Some((replacement, line)) = self.entries.get(text.as_str()) else {
                return false;
            };
            text.clone_from(replacement);
            used.insert(*line);
            changed = true;
            true
        };
        let mut rehashed = BTreeMap::new();
        for record in &mut frame.records {
            match record {
                Record::Occurrence(o) => {
                    // With a column, the label can become the variable's, which the text
                    // diff prints; without one it never does.
                    if o.column.is_empty() {
                        swap(&mut o.label);
                    }
                    swap(&mut o.definition);
                    swap(&mut o.operational_definition);
                    swap(&mut o.quality_note);
                    // The losing values reach premise locks and nothing else, so they are
                    // cleaned too. A named column's standing label is left as it is.
                    for (field, values) in &mut o.row_values {
                        if field == "definition" || field == "label" {
                            *values = std::mem::take(values)
                                .into_iter()
                                .map(|mut value| {
                                    if field == "definition"
                                        || o.column.is_empty()
                                        || value != o.label
                                    {
                                        swap(&mut value);
                                    }
                                    value
                                })
                                .collect();
                        }
                    }
                    let mut listed = false;
                    for row in &mut o.row_texts {
                        listed |= swap(&mut row.operational_definition);
                    }
                    // Listed texts can have become one, or changed places.
                    if listed {
                        let rows: Vec<RowText> = o
                            .row_texts
                            .iter()
                            .map(|row| RowText {
                                operational_definition: row
                                    .operational_definition
                                    .clone()
                                    .or_else(|| o.operational_definition.clone()),
                                unit: row.unit.clone().or_else(|| o.unit.clone()),
                            })
                            .collect();
                        o.state_row_texts(&rows);
                    }
                }
                Record::ValueSet(v) => {
                    let mut relabelled = false;
                    for item in &mut v.items {
                        relabelled |= swap(&mut item.label);
                    }
                    if relabelled {
                        let new =
                            ValueSet::new(std::mem::take(&mut v.items), None, v.locator.clone());
                        rehashed.insert(std::mem::replace(&mut v.hash, new.hash), v.hash.clone());
                        v.items = new.items;
                    }
                }
                _ => {}
            }
        }
        if !rehashed.is_empty() {
            for record in &mut frame.records {
                let Record::Occurrence(o) = record else {
                    continue;
                };
                if let Some(new) = o.valueset.as_ref().and_then(|hash| rehashed.get(hash)) {
                    o.valueset = Some(new.clone());
                }
                let mut moved = false;
                for p in &mut o.population_valuesets {
                    if let Some(new) = rehashed.get(&p.valueset) {
                        p.valueset.clone_from(new);
                        moved = true;
                    }
                }
                if moved {
                    o.population_valuesets.sort();
                    o.population_valuesets.dedup();
                }
            }
        }
        if changed {
            *frame = Frame::new(std::mem::take(&mut frame.records));
        }
    }

    /// # Errors
    /// An entry whose line is not in `used`: it matches no text.
    pub fn check_used(&self, used: &BTreeSet<usize>) -> Result<(), ReadError> {
        let mut unused: Vec<usize> = self
            .entries
            .values()
            .map(|(_, line)| *line)
            .filter(|line| !used.contains(line))
            .collect();
        unused.sort_unstable();
        if unused.is_empty() {
            return Ok(());
        }
        let at: Vec<String> = unused
            .iter()
            .map(|line| format!("{}:{line}", self.path))
            .collect();
        Err(error(
            &at.join(", "),
            "cleaning-unused: the listed text matches no text the list covers; update or remove \
             the entry",
        ))
    }
}
