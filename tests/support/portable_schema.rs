use serde_json::Value;

pub fn assert_portable_flat(path: &str, schema: &Value) {
    let obj = schema
        .as_object()
        .unwrap_or_else(|| panic!("{path}: expected schema object, got {schema}"));
    for forbidden in [
        "$ref",
        "$defs",
        "definitions",
        "$schema",
        "oneOf",
        "anyOf",
        "allOf",
        "not",
        "format",
        "prefixItems",
        "additionalItems",
        "patternProperties",
        "dependentSchemas",
    ] {
        assert!(
            !obj.contains_key(forbidden),
            "{path} contains forbidden schema keyword {forbidden}: {schema}"
        );
    }
    assert!(
        obj.get("type").and_then(Value::as_str).is_some(),
        "{path} must have scalar string type: {schema}"
    );
    if let Some(items) = obj.get("items") {
        assert_portable_flat(&format!("{path}.items"), items);
    }
    if let Some(props) = obj.get("properties").and_then(Value::as_object) {
        for (key, value) in props {
            assert_portable_flat(&format!("{path}.{key}"), value);
        }
    }
}
