use super::*;

#[test]
fn mongo_error_adapter_keeps_operation_context_and_hides_driver_details() {
    let error =
        mongo_error("read a document")(mongodb::error::Error::custom("private connection detail"));
    assert_eq!(
        error.kind(),
        tinystoragedrivers_types::ErrorKind::Unavailable
    );
    assert!(
        error
            .to_string()
            .contains("MongoDB failed to read a document")
    );
    assert!(!error.to_string().contains("private connection detail"));
    assert!(std::error::Error::source(&error).is_some());
}

#[test]
fn transaction_error_preserves_ambiguous_mongo_failure_as_unavailable() {
    let error = transaction_error(
        "commit a conditioned write",
        mongodb::error::Error::custom("ambiguous network failure"),
    );
    assert_eq!(
        error.kind(),
        tinystoragedrivers_types::ErrorKind::Unavailable
    );
    assert!(error.message().contains("commit a conditioned write"));
    assert!(std::error::Error::source(&error).is_some());
}

#[test]
fn definite_write_conflicts_are_retryable_but_ambiguous_commits_are_not() {
    assert!(is_definite_transaction_conflict(Some(112), false, false));
    assert!(is_definite_transaction_conflict(None, true, false));
    assert!(!is_definite_transaction_conflict(Some(112), true, true));
    assert!(!is_definite_transaction_conflict(None, false, true));
    assert!(!is_definite_transaction_conflict(Some(91), false, false));
}

#[test]
fn mongo_command_conflict_maps_to_retryable_storage_conflict() {
    let command: mongodb::error::CommandError =
        serde_json::from_value(serde_json::json!({"code": 112, "message": "write conflict"}))
            .unwrap();
    let error: mongodb::error::Error = mongodb::error::ErrorKind::Command(command).into();

    let mapped = transaction_error("commit a conditioned write", error);
    assert_eq!(mapped.kind(), tinystoragedrivers_types::ErrorKind::Conflict);
    assert!(mapped.message().contains("transaction conflicted"));
}

#[test]
fn unrelated_command_and_index_errors_remain_unavailable() {
    let command: mongodb::error::CommandError = serde_json::from_value(serde_json::json!({
        "code": 11000,
        "errmsg": "duplicate key error index: unrelated_unique dup key"
    }))
    .unwrap();
    let error: mongodb::error::Error = mongodb::error::ErrorKind::Command(command).into();

    assert_eq!(
        duplicate_key_index(&error).as_deref(),
        Some("unrelated_unique")
    );
    let mapped = map_document_write_error(error);
    assert_eq!(
        mapped.kind(),
        tinystoragedrivers_types::ErrorKind::Unavailable
    );
    assert!(std::error::Error::source(&mapped).is_some());

    let command: mongodb::error::CommandError = serde_json::from_value(serde_json::json!({
        "code": 91,
        "message": "not primary"
    }))
    .unwrap();
    let error: mongodb::error::Error = mongodb::error::ErrorKind::Command(command).into();
    let mapped = transaction_error("commit a conditioned write", error);
    assert_eq!(
        mapped.kind(),
        tinystoragedrivers_types::ErrorKind::Unavailable
    );
    assert!(mapped.message().contains("commit a conditioned write"));
}

#[tokio::test]
async fn document_debug_reports_binding_without_logging_client_credentials() {
    let client = Client::with_uri_str(
        "mongodb://test-user:test-secret@127.0.0.1:27017/debug?directConnection=true",
    )
    .await
    .unwrap();
    let documents = MongoDocuments {
        database: client.database("debug"),
        client,
        scope: Scope::new("scope-a").unwrap(),
        clock: std::sync::Arc::new(|| 0),
        transactions: true,
        origin: mongodb::bson::oid::ObjectId::new(),
        condition: None,
    };
    let output = format!("{documents:?}");
    assert!(output.contains("debug"));
    assert!(output.contains("scope-a"));
    assert!(output.contains("transactions: true"));
    assert!(!output.contains("test-secret"));
}

#[test]
fn query_cursor_binding_includes_sort_order() {
    let scope = Scope::new("scope-a").unwrap();
    let ascending = Query::all().sort(Sort::asc("name"));
    let descending = Query::all().sort(Sort::desc("name"));
    assert_ne!(
        fingerprint("items", &scope, &ascending),
        fingerprint("items", &scope, &descending)
    );
}

#[test]
fn mongo_json_conversion_preserves_json_values_and_rejects_unrepresentable_values() {
    let value = serde_json::json!({
        "null": null,
        "bool": true,
        "string": "text",
        "integer": -7,
        "float": 1.25,
        "array": [false, "nested"],
        "object": {"answer": 42}
    });
    let bson = json_to_bson(&value).unwrap();
    assert_eq!(bson_to_json(&bson).unwrap(), value);
    assert!(json_to_bson(&serde_json::json!(u64::MAX)).is_err());
    assert!(bson_to_json(&Bson::Double(f64::NAN)).is_err());
    assert!(bson_to_json(&Bson::ObjectId(mongodb::bson::oid::ObjectId::new())).is_err());
}

#[test]
fn mongo_decode_rejects_malformed_records_and_treats_tombstones_as_absent() {
    assert_eq!(decode(&doc! {DELETED: true}).unwrap(), None);
    assert!(decode(&Document::new()).is_err());
    assert!(decode(&doc! {KEY: "id", VERSION: 0_i64, BODY: {}}).is_err());
    assert!(decode(&doc! {KEY: "id", VERSION: 1_i64}).is_err());

    let row = decode(&doc! {KEY: "id", VERSION: 1_i64, BODY: {"value": 1}})
        .unwrap()
        .unwrap();
    assert_eq!(row.meta.schema, 0);
    assert_eq!(row.meta.created_ms, 0);
    assert_eq!(row.meta.updated_ms, 0);
    assert_eq!(row.meta.expires_ms, None);
}

#[test]
fn mongo_collection_declaration_decode_rejects_missing_fields_and_invalid_json() {
    assert!(decode_spec(&doc! {"rev": 1_i64}).is_err());
    assert!(decode_spec(&doc! {"spec": "{", "rev": 1_i64}).is_err());
    assert!(decode_spec(&doc! {"spec": "{}", "rev": "one"}).is_err());
}

#[test]
fn mongo_index_builders_validate_paths_and_skip_unsupported_nonunique_indexes() {
    use tinystoragedrivers_types::{IndexSpec, SearchSpec};

    let unsupported = CollectionSpec::new("items").index(IndexSpec {
        name: "bad".into(),
        fields: vec!["$invalid".into()],
        unique: false,
    });
    assert!(spec_indexes(&unsupported).unwrap().is_empty());

    let invalid_unique = CollectionSpec::new("items").index(IndexSpec {
        name: "bad".into(),
        fields: vec!["nested.$invalid".into()],
        unique: true,
    });
    assert!(spec_indexes(&invalid_unique).is_err());

    let valid_unique = CollectionSpec::new("items").index(IndexSpec {
        name: "email".into(),
        fields: vec!["email".into()],
        unique: true,
    });
    let indexes = spec_indexes(&valid_unique).unwrap();
    assert_eq!(indexes.len(), 1);
    assert_eq!(indexes[0].options.as_ref().unwrap().unique, Some(true));

    assert!(
        text_index(&SearchSpec { fields: vec![] })
            .unwrap()
            .is_none()
    );
    assert!(
        text_index(&SearchSpec {
            fields: vec!["$bad".into()]
        })
        .is_err()
    );
    assert!(
        text_index(&SearchSpec {
            fields: vec!["nested.$bad".into()]
        })
        .is_err()
    );
    assert!(
        text_index(&SearchSpec {
            fields: vec!["body".into()]
        })
        .unwrap()
        .is_some()
    );
}

#[test]
fn in_transaction_maps_an_ambiguous_failure_to_the_named_step() {
    let error = Err::<(), _>(mongodb::error::Error::custom("private driver detail"))
        .in_transaction("commit a document transaction")
        .unwrap_err();
    assert_eq!(
        error.kind(),
        tinystoragedrivers_types::ErrorKind::Unavailable
    );
    assert_eq!(
        error.message(),
        "MongoDB failed to commit a document transaction"
    );
}
