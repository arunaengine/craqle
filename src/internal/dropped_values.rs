//! Names what the JSON-LD reader leaves out of a document without an error.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{BTreeSet, HashMap};

use oxjsonld::JsonLdParser;
use oxrdf::{BlankNodeRef, Literal, NamedNodeRef, NamedOrBlankNode, Quad, Term, vocab::rdf};
use serde_json::{Value, json};

use crate::rocrate::{
    JSONLD_BASE_IRI, ROCRATE_CONTEXT_URL, RoCrateError, collect_context_terms, inline_used_context,
    label_blank_nodes, load_context,
};

/// What an import of a JSON-LD document would leave out without an error.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DroppedValues {
    /// Property names that no context of the document defines.
    pub unknown_properties: BTreeSet<String>,
    /// Types, language tags and property addresses that are no valid RDF.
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

/// Reads `jsonld` as an import does and names what the import would leave out. It checks nothing
/// else: the import itself refuses a document that is broken or too large, and invalid ids are
/// not named here. A type like `my_ns:Type` without a definition of `my_ns` is not named either,
/// since `./my_ns:Type` reads the same and is kept.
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
    // A context of a type reaches a nested entity only as long as this one has an id.
    let mut terms = HashMap::new();
    collect_context_terms(context, &mut terms, false);
    label_blank_nodes(&mut document, "", true, &terms);
    inline_used_context(&mut document);
    let bytes = serde_json::to_vec(&document)?;
    drop(document);

    let failed = |error: String| RoCrateError::JsonLd(error);
    // The lenient reader keeps, as they are written, the values that the usual one drops.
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
        if NamedNodeRef::new(property).is_err() {
            // A name that no context defines stays a name; an address has a scheme.
            match property.contains(':') {
                true => self.invalid_value(quad, InvalidKind::Property, property),
                false => _ = self.unknown_properties.insert(property.to_owned()),
            }
        }
        match &quad.object {
            Term::NamedNode(node) if quad.predicate == rdf::TYPE => {
                let name = node.as_str();
                if NamedNodeRef::new(name).is_err() {
                    let name = name.strip_prefix(JSONLD_BASE_IRI).unwrap_or(name);
                    self.invalid_value(quad, InvalidKind::Type, name);
                }
            }
            Term::BlankNode(node) if quad.predicate == rdf::TYPE => {
                if BlankNodeRef::new(node.as_str()).is_err() {
                    self.invalid_value(quad, InvalidKind::Type, &format!("_:{}", node.as_str()));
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
        let entity = match &quad.subject {
            NamedOrBlankNode::NamedNode(node) => {
                let id = node.as_str();
                match id.strip_prefix(JSONLD_BASE_IRI).unwrap_or(id) {
                    "" => "./".to_owned(),
                    id => id.to_owned(),
                }
            }
            NamedOrBlankNode::BlankNode(node) => format!("_:{}", node.as_str()),
        };
        self.invalid.insert(InvalidValue {
            entity,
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

    // A name that no context defines hides no invalid value, and the root entity keeps its id.
    #[test]
    fn names_root_values() {
        let note = json!({ "@value": "x", "@language": "en_US" });
        let root = json!({ "@id": "./", "@type": "Dataset", "my note": note });
        let dropped = dropped_values(&document(json!(ROCRATE_CONTEXT_URL), root)).unwrap();
        assert_eq!(names(&dropped), ["my note"]);
        let found: Vec<_> = (dropped.invalid.iter())
            .map(|value| (value.kind, value.entity.as_str(), value.value.as_str()))
            .collect();
        assert_eq!(found, [(InvalidKind::Language, "./", "en_US")]);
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

    // The document's own contexts are read as they are written.
    #[test]
    fn own_contexts_kept() {
        let file = json!({ "@id": "a.csv", "@type": ["File", "Own"], "checksum": "ab" });
        for vocabulary in ["vocab/", "", "https://example.org/"] {
            let own = json!([ROCRATE_CONTEXT_URL, { "@vocab": vocabulary }]);
            let dropped = dropped_values(&document(own, file.clone())).unwrap();
            assert!(dropped.is_empty(), "{vocabulary}: {dropped:?}");
        }
        for own in [
            json!([ROCRATE_CONTEXT_URL, { "@vocab": null }]),
            json!([null, ROCRATE_CONTEXT_URL]),
        ] {
            let dropped = dropped_values(&document(own, file.clone())).unwrap();
            assert_eq!(
                (names(&dropped), dropped.invalid.len()),
                (vec!["checksum"], 0)
            );
        }
        let nested = json!({
            "@context": { "@propagate": false, "author": "http://schema.org/author",
                "name": "http://schema.org/name" },
            "@id": "./", "author": { "@id": "#p", "name": "A" },
        });
        assert_eq!(
            names(&dropped_values(&nested.to_string()).unwrap()),
            ["name"]
        );
    }

    #[test]
    fn names_broken_types() {
        let file = json!({
            "@id": "a.csv", "urn:example:a b": "c",
            "@type": ["File", "_:bad type", "a b", "//[::1]/T", "zzz:Type", "#my:T", "./my_ns:T"],
        });
        let dropped = dropped_values(&document(json!(ROCRATE_CONTEXT_URL), file)).unwrap();
        let found: Vec<_> = (dropped.invalid.iter())
            .map(|value| (value.kind, value.value.as_str()))
            .collect();
        for expected in [
            (InvalidKind::Type, "_:bad type"),
            (InvalidKind::Type, "a b"),
            (InvalidKind::Property, "urn:example:a b"),
        ] {
            assert!(found.contains(&expected), "{expected:?} in {found:?}");
        }
        assert_eq!((found.len(), dropped.unknown_properties.len()), (3, 0));
    }

    // A nested entity without an id is read with the context of the type around it, as an import
    // reads it.
    #[test]
    fn nested_types_kept() {
        let own = json!({ "File": {
            "@id": "http://schema.org/MediaObject",
            "@context": { "my_ns": "https://example.org/" },
        } });
        let nested = json!({ "@type": "my_ns:a b" });
        let file = json!({ "@id": "a.csv", "@type": "File", "mentions": nested });
        let dropped = dropped_values(&document(json!([ROCRATE_CONTEXT_URL, own]), file)).unwrap();
        let found: Vec<_> = (dropped.invalid.iter()).map(|value| &value.value).collect();
        assert_eq!(found, ["https://example.org/a b"]);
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
