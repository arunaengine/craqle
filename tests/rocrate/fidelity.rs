//! Checks preservation of RO-Crate metadata and version identifiers.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

#[path = "../support.rs"]
mod support;

use craqle::{
    CanonicalJsonLd, CraqleError, CraqleNode, CreateCrateRequest, GraphId, RoCrateError,
    canonicalize_jsonld, validate_rocrate_jsonld,
};
use proptest::prelude::*;
use serde_json::{Value, json};
use support::{public_policy, writer_auth};

fn crate_document(context: Value, version: Option<&str>, license: Option<Value>) -> String {
    let mut metadata = json!({
        "@id": "ro-crate-metadata.json",
        "@type": "CreativeWork",
        "about": {"@id": "./"}
    });
    if let Some(version) = version {
        metadata["conformsTo"] = json!({"@id": version});
    }

    let mut root = json!({
        "@id": "./",
        "@type": "Dataset",
        "name": "Fidelity crate",
        "description": "JSON-LD projection fidelity",
        "datePublished": "2026-07-23"
    });
    if let Some(license) = license {
        root["license"] = license;
    }

    json!({
        "@context": context,
        "@graph": [metadata, root]
    })
    .to_string()
}

fn checked_document(jsonld: &str) {
    let directory = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(directory.path()).unwrap();
    node.validate_rocrate_document_checked_with_policy(
        &writer_auth(),
        GraphId::new("urn:test:fidelity"),
        jsonld,
        public_policy(),
    )
    .unwrap();
}

fn roundtrip_document(jsonld: &str) -> (String, Option<Value>) {
    let directory = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(directory.path()).unwrap();
    let graph = GraphId::new("urn:test:fidelity-roundtrip");
    node.apply_rocrate_document_checked_with_policy(
        &writer_auth(),
        graph.clone(),
        jsonld,
        public_policy(),
    )
    .unwrap();
    let exported = node.export_rocrate(&writer_auth(), &graph).unwrap();
    let exported_value: Value = serde_json::from_str(&exported).unwrap();
    let license = exported_value["@graph"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entity| entity["@id"] == graph.as_str())
        .and_then(|root| root.get("license"))
        .cloned();
    (canonicalize_jsonld(&exported).unwrap().nquads, license)
}

#[test]
fn accepts_both_contexts() {
    for version in ["1.1", "1.2"] {
        let context = format!("https://w3id.org/ro/crate/{version}/context");
        let specification = format!("https://w3id.org/ro/crate/{version}");
        checked_document(&crate_document(json!(context), Some(&specification), None));
    }

    let mut aliased: Value = serde_json::from_str(&crate_document(
        json!([
            "https://w3id.org/ro/crate/1.2/context",
            {"title": "http://schema.org/name"}
        ]),
        Some("https://w3id.org/ro/crate/1.2"),
        None,
    ))
    .unwrap();
    let root = aliased["@graph"][1].as_object_mut().unwrap();
    root.remove("name");
    root.insert("title".to_string(), json!("Aliased title"));
    checked_document(&aliased.to_string());
}

#[test]
fn accepts_workflow_context() {
    checked_document(&crate_document(
        json!([
            "https://w3id.org/ro/crate/1.2/context",
            "https://w3id.org/ro/terms/workflow-run/context"
        ]),
        Some("https://w3id.org/ro/crate/1.2"),
        None,
    ));
}

#[test]
fn accepts_keyword_aliases() {
    let license = json!([
        {"idAlias": "https://spdx.org/licenses/Apache-2.0"},
        {"@value": "frei", "@language": "de"}
    ]);
    let document = json!({
        "@context": [
            "https://w3id.org/ro/crate/1.2/context",
            {
                "graphItems": "@graph",
                "idAlias": "@id",
                "typeAlias": "@type"
            }
        ],
        "graphItems": [
            {
                "idAlias": "ro-crate-metadata.json",
                "typeAlias": "CreativeWork",
                "about": {"idAlias": "./"},
                "conformsTo": {"idAlias": "https://w3id.org/ro/crate/1.2"}
            },
            {
                "idAlias": "./",
                "typeAlias": "Dataset",
                "name": "Aliased crate",
                "description": "Keyword aliases remain singular",
                "datePublished": "2026-07-23",
                "license": license
            }
        ]
    });

    let (_, exported_license) = roundtrip_document(&document.to_string());
    assert_eq!(exported_license, Some(license));
}

#[test]
fn rejects_missing_context() {
    let document: Value = serde_json::from_str(&crate_document(
        json!("https://w3id.org/ro/crate/1.2/context"),
        Some("https://w3id.org/ro/crate/1.2"),
        None,
    ))
    .unwrap();
    let mut missing = document.clone();
    missing.as_object_mut().unwrap().remove("@context");
    let mut null = document;
    null["@context"] = Value::Null;
    let directory = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(directory.path()).unwrap();

    for invalid in [missing, null] {
        assert!(matches!(
            validate_rocrate_jsonld(&invalid.to_string()),
            Err(RoCrateError::UnsupportedJsonLd(message)) if message.contains("@context")
        ));
        assert!(matches!(
            node.validate_rocrate_document_checked_with_policy(
                &writer_auth(),
                GraphId::new("urn:test:context"),
                &invalid.to_string(),
                public_policy(),
            ),
            Err(CraqleError::RoCrate(RoCrateError::UnsupportedJsonLd(message)))
                if message.contains("@context")
        ));
    }
}

#[test]
fn license_shapes_roundtrip() {
    let context = json!([
        "https://w3id.org/ro/crate/1.2/context",
        {
            "cc": "https://creativecommons.org/licenses/",
            "ex": "https://example.org/vocab/"
        }
    ]);
    let fixtures = [
        (None, Vec::<&str>::new()),
        (
            Some(json!("MIT")),
            vec!["<http://schema.org/license> \"MIT\""],
        ),
        (
            Some(json!({"@id": "https://spdx.org/licenses/Apache-2.0"})),
            vec!["<http://schema.org/license> <https://spdx.org/licenses/Apache-2.0>"],
        ),
        (
            Some(json!({"@id": "cc:by"})),
            vec!["<http://schema.org/license> <https://creativecommons.org/licenses/by>"],
        ),
        (
            Some(json!([{"@id": "https://example.org/licenses/single"}])),
            vec!["<http://schema.org/license> <https://example.org/licenses/single>"],
        ),
        (
            Some(json!({
                "@type": "CreativeWork",
                "name": "Custom license",
                "ex:code": "custom-α"
            })),
            vec![
                "<http://schema.org/license> _:b",
                "<https://example.org/vocab/code> \"custom-α\"",
            ],
        ),
        (
            Some(json!([
                "Unicode 许可",
                {"@id": "https://example.org/licenses/custom"},
                {"@value": "frei", "@language": "de"},
                {
                    "@value": "L-42",
                    "@type": "https://example.org/vocab/licenseCode"
                }
            ])),
            vec![
                "<http://schema.org/license> \"Unicode 许可\"",
                "<http://schema.org/license> <https://example.org/licenses/custom>",
                "\"frei\"@de",
                "\"L-42\"^^<https://example.org/vocab/licenseCode>",
            ],
        ),
    ];

    for (license, expected) in fixtures {
        let expected_shape = license.clone();
        let document = crate_document(
            context.clone(),
            Some("https://w3id.org/ro/crate/1.2"),
            license,
        );
        checked_document(&document);
        let CanonicalJsonLd { nquads, .. } = canonicalize_jsonld(&document).unwrap();
        let (projected, exported_shape) = roundtrip_document(&document);
        assert_eq!(exported_shape, expected_shape);
        if expected.is_empty() {
            assert!(!projected.contains("<http://schema.org/license>"));
        }
        for expected in expected {
            assert!(
                nquads.contains(expected),
                "missing `{expected}` in:\n{nquads}"
            );
            assert!(
                projected.contains(expected),
                "round trip lost `{expected}` in:\n{projected}"
            );
        }
    }
}

#[test]
fn future_version_exact() {
    let directory = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(directory.path()).unwrap();
    let document = crate_document(
        json!("https://w3id.org/ro/crate/1.2/context"),
        Some("https://w3id.org/ro/crate/9.9"),
        None,
    );
    let error = node
        .validate_rocrate_document_checked_with_policy(
            &writer_auth(),
            GraphId::new("urn:test:version"),
            &document,
            public_policy(),
        )
        .unwrap_err();

    assert!(matches!(
        error,
        CraqleError::RoCrate(RoCrateError::UnknownVersion(version))
            if version == "https://w3id.org/ro/crate/9.9"
    ));
}

#[test]
fn unknown_context_fails() {
    let document = crate_document(
        json!([
            "https://w3id.org/ro/crate/1.2/context",
            "https://example.invalid/essential-context"
        ]),
        Some("https://w3id.org/ro/crate/1.2"),
        None,
    );
    assert!(matches!(
        canonicalize_jsonld(&document),
        Err(RoCrateError::JsonLd(_))
    ));

    let directory = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(directory.path()).unwrap();
    assert!(matches!(
        node.validate_rocrate_document_checked_with_policy(
            &writer_auth(),
            GraphId::new("urn:test:context"),
            &document,
            public_policy(),
        ),
        Err(CraqleError::RoCrate(RoCrateError::JsonLd(_)))
    ));
}

#[test]
fn scaffold_license_optional() {
    let directory = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(directory.path()).unwrap();
    let graph = GraphId::new("urn:test:no-license");
    node.create_crate(
        &writer_auth(),
        CreateCrateRequest::new(
            graph.clone(),
            "No license",
            "License is optional metadata",
            "2026-07-23",
            None,
            public_policy(),
        ),
    )
    .unwrap();

    assert!(node.graph_violations(&graph).unwrap().is_empty());
    let exported: Value =
        serde_json::from_str(&node.export_rocrate(&writer_auth(), &graph).unwrap()).unwrap();
    let root = exported["@graph"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entity| entity["@id"] == graph.as_str())
        .unwrap();
    assert!(root.get("license").is_none());
}

proptest! {
    #[test]
    fn digest_is_stable(value in ".{0,64}") {
        let document = crate_document(
            json!("https://w3id.org/ro/crate/1.2/context"),
            Some("https://w3id.org/ro/crate/1.2"),
            Some(json!({
                "@type": "CreativeWork",
                "name": value
            })),
        );
        let pretty = serde_json::to_string_pretty(
            &serde_json::from_str::<Value>(&document).unwrap()
        ).unwrap();
        let first = canonicalize_jsonld(&document).unwrap();
        let second = canonicalize_jsonld(&pretty).unwrap();
        prop_assert_eq!(first, second);
    }
}

/// What people notice as missing when a crate of another program is opened and saved again.
fn foreign_crate() -> Value {
    json!({
        "@context": "https://w3id.org/ro/crate/1.1/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": [
                    {"@id": "https://w3id.org/ro/crate/1.1"},
                    {"@id": "https://w3id.org/workflowhub/workflow-ro-crate/1.0"}
                ],
                "about": {"@id": "./"}
            },
            {
                "@id": "./",
                "@type": "Dataset",
                "name": [
                    {"@value": "Bodenproben", "@language": "de"},
                    {"@value": "Soil samples", "@language": "en"}
                ],
                "description": {"@value": "Proben aus Gießen", "@language": "de"},
                "datePublished": "2026-07-23",
                "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
                "mentions": [{"@id": "#rules"}, {"@id": "https://example.org/soil"}],
                "hasPart": {"@id": "images/"}
            },
            {
                "@id": "images/",
                "@type": "Dataset",
                "name": "Images",
                "hasPart": [{"@id": "images/a.png"}, {"@id": "images/raw/"}]
            },
            {"@id": "images/a.png", "@type": "File", "name": "First image"},
            {
                "@id": "images/raw/",
                "@type": "Dataset",
                "name": "Raw",
                "hasPart": {"@id": "images/raw/b.tif"}
            },
            {
                "@id": "images/raw/b.tif",
                "@type": "File",
                "name": "Raw image",
                "author": {"@id": "#ada"}
            },
            {"@id": "#ada", "@type": "Person", "name": "Ada"},
            {
                "@id": "https://example.org/soil",
                "@type": "https://schema.org/Dataset",
                "name": "Soil data of another group"
            },
            {
                "@id": "#rules",
                "@type": "http://www.w3.org/ns/dx/prof#ResourceDescriptor",
                "http://www.w3.org/ns/dx/prof#hasArtifact": {"@id": "images/a.png"}
            },
            {
                "@id": "#sort",
                "@type": [
                    "CreateAction",
                    "http://schema.org/Gene",
                    "https://schema.org/Action",
                    "http://www.w3.org/2000/01/rdf-schema#Class"
                ],
                "name": "Sorted the images",
                "result": {"@id": "images/a.png"}
            }
        ]
    })
}

/// Imports `document` into a new store.
fn stored_crate(document: &str) -> (tempfile::TempDir, CraqleNode, GraphId) {
    let directory = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(directory.path()).unwrap();
    let graph = GraphId::new("urn:test:unchanged");
    let (auth, policy) = (writer_auth(), public_policy());
    node.apply_rocrate_document_checked_with_policy(&auth, graph.clone(), document, policy)
        .unwrap();
    (directory, node, graph)
}

/// What saving the unchanged export of `document` would change.
fn unchanged_save(document: &Value) -> (Value, Vec<String>) {
    let (_directory, node, graph) = stored_crate(&document.to_string());
    let exported = node.export_rocrate(&writer_auth(), &graph).unwrap();
    let changes = node.plan_rocrate_document_checked(&writer_auth(), &graph, &exported);
    let changes = changes.unwrap().into_iter();
    let changes = changes.map(|change| format!("{change:?}")).collect();
    (serde_json::from_str(&exported).unwrap(), changes)
}

// A context can read texts as a map from languages or other keys, also for some types only.
#[test]
fn mapped_values_stay() {
    let languages = json!({
        "description": {"@id": "http://schema.org/description", "@container": "@language"},
        "license": {"@id": "http://schema.org/license", "@container": "@language"}
    });
    let index = json!({
        "description": {
            "@id": "http://schema.org/description",
            "@container": "@index",
            "@language": "de"
        }
    });
    let scoped = json!({
        "Dataset": {"@id": "http://schema.org/Dataset", "@context": languages},
        "File": {"@id": "http://schema.org/MediaObject", "@context": languages},
        "Person": {
            "@id": "http://schema.org/Person",
            "@context": {"name": {"@id": "http://schema.org/name", "@container": "@index"}}
        }
    });
    let prefixed = json!({
        "Dataset": {"@id": "schema:Dataset", "@context": languages},
        "File": {"@id": "schema:MediaObject", "@context": languages},
        "title": "schema:name"
    });
    let vocab = json!({
        "@vocab": "http://schema.org/",
        "Dataset": {"@context": languages},
        "File": {"@id": "MediaObject", "@context": languages}
    });
    // Neither a later prefix nor a vocabulary changes a term that has a definition.
    let later = json!([prefixed, {"schema": "https://schema.org/"}]);
    let secure = json!([languages, {"@vocab": "https://schema.org/"}]);
    for context in [languages, index, scoped, prefixed, vocab, later, secure] {
        let mut document = foreign_crate();
        let mut contexts = vec![document["@context"].clone()];
        match &context {
            Value::Array(several) => contexts.extend(several.clone()),
            one => contexts.push(one.clone()),
        }
        document["@context"] = Value::Array(contexts);
        document["@graph"][1]["description"] = json!({"de": "Proben"});
        document["@graph"][3]["description"] = json!({"de": "Bild"});
        if context.to_string().contains("license") {
            document["@graph"][1]["license"] =
                json!({"de": "Nur Forschung", "en": "Research only"});
        }
        let (exported, changes) = unchanged_save(&document);
        assert_eq!(changes, Vec::<String>::new(), "{context}");
        assert!(
            exported
                .to_string()
                .contains(r#"{"@language":"de","@value":"Bild"}"#)
        );
    }
}

// The context of such a document says all there is about its terms.
#[test]
fn own_context_stays() {
    let mut document = foreign_crate();
    let terms = [
        "name",
        "description",
        "datePublished",
        "license",
        "about",
        "mentions",
    ];
    let types = [
        "Dataset",
        "CreativeWork",
        "hasPart",
        "author",
        "result",
        "CreateAction",
    ];
    let mut context: serde_json::Map<_, _> = (terms.iter().chain(&types))
        .map(|term| (term.to_string(), json!(format!("http://schema.org/{term}"))))
        .collect();
    let conforms_to = "http://purl.org/dc/terms/conformsTo";
    context.insert("conformsTo".to_string(), json!(conforms_to));
    context.insert("File".to_string(), json!("http://schema.org/MediaObject"));
    document["@context"] = Value::Object(context);
    document["@graph"][6]["@type"] = json!("http://schema.org/Person");
    let (exported, changes) = unchanged_save(&document);
    assert_eq!(changes, Vec::<String>::new());
    assert!(
        exported
            .to_string()
            .contains(r#""@type":"http://schema.org/Person""#)
    );
}

// Earlier releases stored the word `File` as a name that nobody else knows. Readers of an export
// find the short form of it, unless the context gives the word a meaning or properties of its own.
#[test]
fn known_types_short() {
    let mut document = foreign_crate();
    let older = "http://schema.org/File";
    let table = json!({"@id": "table.csv", "@type": older, "name": "Table"});
    let mentioned = json!({"@id": "https://example.org/a.pdf", "@type": older, "name": "Paper"});
    document["@graph"]
        .as_array_mut()
        .unwrap()
        .extend([table, mentioned]);
    let root = document["@graph"][1].as_object_mut().unwrap();
    root.insert(
        "hasPart".into(),
        json!([{"@id": "images/"}, {"@id": "table.csv"}]),
    );
    root.insert(
        "mentions".into(),
        json!({"@id": "https://example.org/a.pdf"}),
    );
    let types = |document: &Value| {
        let (exported, changes) = unchanged_save(document);
        let entries = exported["@graph"].as_array().unwrap().clone();
        let found = |id: &str| {
            let entry = entries.iter().find(|entry| entry["@id"] == id).unwrap();
            entry["@type"].clone()
        };
        let found = [found("./table.csv"), found("https://example.org/a.pdf")];
        (found, changes.len())
    };
    // Saving gives the file the right type. One that is only mentioned is no part of the dataset.
    assert_eq!(types(&document), ([json!("File"), json!(older)], 2));
    let title = json!({"name": "http://purl.org/dc/terms/title"});
    let scoped = json!({"File": {"@id": "http://schema.org/MediaObject", "@context": title}});
    let context = document["@context"].take();
    for own in [json!({"File": "http://example.org/File"}), scoped] {
        document["@context"] = json!([context, own]);
        assert_eq!(types(&document), ([json!(older), json!(older)], 0));
    }
}

// A date with a type stays a plain text for the readers of an export.
#[test]
fn typed_date_plain() {
    let mut document = foreign_crate();
    document["@graph"][1]["datePublished"] =
        json!({"@value": "2026-07-23", "@type": "http://www.w3.org/2001/XMLSchema#date"});
    let (exported, _) = unchanged_save(&document);
    assert!(
        exported
            .to_string()
            .contains(r#""datePublished":"2026-07-23""#)
    );
}

#[test]
fn export_saves_unchanged() {
    let fixtures = [
        "valid-1.1.json",
        "valid-1.2.json",
        "valid-1.3.json",
        "array-1.3.json",
        "bioschemas-1.3.json",
        "custom-1.3.json",
    ];
    let fixtures = fixtures.map(|name| {
        let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/rocrate");
        (
            name,
            std::fs::read_to_string(format!("{folder}/{name}")).unwrap(),
        )
    });
    let mut typed = foreign_crate();
    let terms = json!({
        "hasPart": {"@id": "http://schema.org/hasPart", "@type": "@id"},
        "name": {"@id": "http://schema.org/name", "@container": "@set"}
    });
    typed["@context"] = json!([typed["@context"], terms]);
    typed["@graph"][2]["hasPart"] = json!(["images/a.png", "images/raw/", "./scan:1/c.png"]);
    let scan = json!({"@id": "./scan:1/c.png", "@type": "File", "name": "Scan"});
    typed["@graph"].as_array_mut().unwrap().push(scan);
    let foreign = [foreign_crate(), typed].map(|document| ("foreign", document.to_string()));
    let mut lost = Vec::new();
    for (name, document) in fixtures.into_iter().chain(foreign) {
        let (_directory, node, graph) = stored_crate(&document);
        let exported = node.export_rocrate(&writer_auth(), &graph).unwrap();
        let changes = node.plan_rocrate_document_checked(&writer_auth(), &graph, &exported);
        lost.extend(changes.unwrap().into_iter().map(|change| (name, change)));
    }
    assert!(lost.is_empty(), "{lost:#?}");
}
