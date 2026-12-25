//! Names what the JSON-LD reader leaves out of a document without an error.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::BTreeSet;

use oxjsonld::JsonLdParser;
use oxrdf::{Literal, NamedNode, Quad, Term, vocab::rdf};
use serde_json::{Value, json};

use crate::rocrate::{
    JSONLD_BASE_IRI, ROCRATE_CONTEXT_URL, RoCrateError, inline_used_context, load_context,
};

/// The vocabulary that a name without a definition gets during the check.
const UNKNOWN_VOCABULARY: &str = "https://craqle.invalid/unknown/";

/// What an import of a JSON-LD document would leave out without an error.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DroppedValues {
    /// Property names that no context of the document defines.
    pub unknown_properties: BTreeSet<String>,
    /// Values that are no valid RDF.
    pub invalid: BTreeSet<InvalidValue>,
}

/// One value that is no valid RDF, with the entity and the property that hold it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct InvalidValue {
    pub entity: String,
    pub property: String,
    pub kind: InvalidKind,
    pub value: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum InvalidKind {
    /// The address of a type.
    Type,
    /// The language tag of a text.
    Language,
    /// The address that the property stands for.
    Property,
}

/// Reads `jsonld` as an import does and names what the import would leave out. The document needs
/// no root entity; one that cannot be read at all is an error.
pub fn dropped_values(jsonld: &str) -> Result<DroppedValues, RoCrateError> {
    let mut document: Value = serde_json::from_str(jsonld)?;
    let Some(object) = document.as_object_mut() else {
        return Err(RoCrateError::UnsupportedJsonLd(
            "top-level JSON-LD document must be an object".to_owned(),
        ));
    };
    let context = object.entry("@context").or_insert(Value::Null);
    if context.is_null() {
        *context = json!(ROCRATE_CONTEXT_URL);
    }
    inline_used_context(&mut document);
    // A vocabulary of the document's own comes later and wins, so it leaves no name unknown.
    let mut contexts = vec![json!({ "@vocab": UNKNOWN_VOCABULARY })];
    match document["@context"].take() {
        Value::Array(own) => contexts.extend(own),
        own => contexts.push(own),
    }
    document["@context"] = Value::Array(contexts);

    let bytes = serde_json::to_vec(&document)?;
    let failed = |error: String| RoCrateError::JsonLd(error);
    // The lenient reader keeps the values that the usual one drops.
    let reader = JsonLdParser::new()
        .with_base_iri(JSONLD_BASE_IRI)
        .map_err(|error| failed(error.to_string()))?
        .lenient()
        .for_slice(&bytes)
        .with_load_document_callback(|url, _| load_context(url));
    let mut dropped = DroppedValues::default();
    for quad in reader {
        dropped.note(&quad.map_err(|error| failed(error.to_string()))?);
    }
    Ok(dropped)
}

impl DroppedValues {
    pub fn is_empty(&self) -> bool {
        self.unknown_properties.is_empty() && self.invalid.is_empty()
    }

    fn note(&mut self, quad: &Quad) {
        let property = quad.predicate.as_str();
        if let Some(name) = property.strip_prefix(UNKNOWN_VOCABULARY) {
            self.unknown_properties.insert(name.to_owned());
            return;
        }
        if NamedNode::new(property).is_err() {
            self.invalid_value(quad, InvalidKind::Property, property);
        }
        match &quad.object {
            Term::NamedNode(node) if quad.predicate == rdf::TYPE => {
                // A type without a definition is read relative to the document.
                let name = node.as_str().strip_prefix(UNKNOWN_VOCABULARY);
                let address = match name {
                    Some(name) => format!("{JSONLD_BASE_IRI}{name}"),
                    None => node.as_str().to_owned(),
                };
                if NamedNode::new(address).is_err() {
                    let value = name.unwrap_or(node.as_str());
                    self.invalid_value(quad, InvalidKind::Type, value);
                }
            }
            Term::Literal(literal) => {
                if let Some(language) = literal.language()
                    && Literal::new_language_tagged_literal("", language).is_err()
                {
                    self.invalid_value(quad, InvalidKind::Language, language);
                }
            }
            _ => {}
        }
    }

    fn invalid_value(&mut self, quad: &Quad, kind: InvalidKind, value: &str) {
        let subject = quad.subject.to_string();
        let entity = subject.trim_start_matches('<').trim_end_matches('>');
        self.invalid.insert(InvalidValue {
            entity: entity.replacen(JSONLD_BASE_IRI, "", 1),
            property: quad.predicate.as_str().to_owned(),
            kind,
            value: value.to_owned(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(context: Value, file: Value) -> String {
        json!({ "@context": context, "@graph": [file] }).to_string()
    }

    fn names(dropped: &DroppedValues) -> Vec<&str> {
        dropped
            .unknown_properties
            .iter()
            .map(String::as_str)
            .collect()
    }

    #[test]
    fn names_unknown_properties() {
        let file = json!({
            "@id": "data/a.csv", "@type": "File", "name": "a", "checksum": "ab",
            "wasGeneratedBy": { "@id": "#run" }, "my note": [1, 2], "sha512": "cd",
        });
        let dropped = dropped_values(&document(json!(ROCRATE_CONTEXT_URL), file.clone())).unwrap();
        assert_eq!(
            names(&dropped),
            ["checksum", "my note", "sha512", "wasGeneratedBy"]
        );
        assert!(dropped.invalid.is_empty(), "{dropped:?}");

        // Names that a context of the document defines are kept, all of them with a vocabulary.
        let own = json!([ROCRATE_CONTEXT_URL, { "checksum": "https://example.org/checksum" }]);
        let dropped = dropped_values(&document(own, file.clone())).unwrap();
        assert_eq!(names(&dropped), ["my note", "sha512", "wasGeneratedBy"]);
        let all = json!([ROCRATE_CONTEXT_URL, { "@vocab": "https://example.org/" }]);
        let dropped = dropped_values(&document(all, file)).unwrap();
        assert!(dropped.unknown_properties.is_empty(), "{dropped:?}");
    }

    #[test]
    fn names_invalid_values() {
        let file = json!({
            "@id": "data/a.csv", "@type": ["File", "https://example.org/a b", "Own"],
            "name": { "@value": "a", "@language": "not a tag" },
            "description": { "@value": "b", "@language": "en-GB" },
            "https://example.org/x y": "c",
        });
        let dropped = dropped_values(&document(json!(ROCRATE_CONTEXT_URL), file)).unwrap();
        let found: Vec<_> = (dropped.invalid.iter())
            .map(|value| (value.kind, value.entity.as_str(), value.value.as_str()))
            .collect();
        for expected in [
            (InvalidKind::Type, "data/a.csv", "https://example.org/a b"),
            (InvalidKind::Language, "data/a.csv", "not a tag"),
            (
                InvalidKind::Property,
                "data/a.csv",
                "https://example.org/x y",
            ),
        ] {
            assert!(found.contains(&expected), "{expected:?} in {found:?}");
        }
        assert_eq!(found.len(), 3);
    }

    #[test]
    fn usual_crate_complete() {
        let file = json!({ "@id": "a.csv", "@type": ["File", "Own"], "name": "a", "zzz:foo": 1 });
        let whole = document(json!(ROCRATE_CONTEXT_URL), file.clone());
        assert!(dropped_values(&whole).unwrap().is_empty());
        let bare = json!({ "@graph": [file] }).to_string();
        assert!(dropped_values(&bare).unwrap().is_empty());
        assert!(dropped_values("[]").is_err());
        assert!(dropped_values("no document").is_err());
    }

    // What the check names is what an import leaves out, and nothing else is.
    #[test]
    fn matches_import() {
        let file = json!({
            "@id": "a.csv", "@type": ["File", "https://example.org/a b", "Own"], "name": "a",
            "checksum": "ab", "https://example.org/x y": "c",
        });
        let kept = json!({ "@id": "a.csv", "@type": ["File", "Own"], "name": "a" });
        let context = json!(ROCRATE_CONTEXT_URL);
        let read = |file| crate::canonicalize_jsonld(&document(context.clone(), file)).unwrap();
        assert_eq!(read(file.clone()).nquads, read(kept.clone()).nquads);
        let dropped = dropped_values(&document(context.clone(), file)).unwrap();
        assert_eq!(
            (names(&dropped), dropped.invalid.len()),
            (vec!["checksum"], 2)
        );
        assert!(
            dropped_values(&document(context.clone(), kept))
                .unwrap()
                .is_empty()
        );
    }
}
