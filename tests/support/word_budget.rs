use serde_json::Value;

fn schema_description_words(node: &Value) -> usize {
    match node {
        Value::Object(fields) => fields
            .iter()
            .map(|(key, value)| {
                if key == "description" {
                    value.as_str().unwrap().split_whitespace().count()
                } else {
                    schema_description_words(value)
                }
            })
            .sum(),
        Value::Array(items) => items.iter().map(schema_description_words).sum(),
        _ => 0,
    }
}

pub fn advertised_words(instructions: &str, tools: &[Value]) -> usize {
    let mut words = instructions.split_whitespace().count();
    for tool in tools {
        let text = tool["description"].as_str().unwrap();
        // The host line contains user-selected paths and machine-specific names.
        let body = if tool["name"] == "exec" {
            text.split_once("\n\nHost: ").unwrap().0
        } else {
            text
        };
        words += body.split_whitespace().count() + schema_description_words(&tool["inputSchema"]);
    }
    words
}
