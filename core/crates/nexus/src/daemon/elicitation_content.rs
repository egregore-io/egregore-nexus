//! Check an operator's `elicitation/create` form answer against the schema that was offered.
//!
//! The broker refuses an `accept` whose content the offered `requestedSchema` does not allow,
//! before the offer is consumed or anything is written natively: a key the form never showed,
//! a choice outside the listed `oneOf`/`anyOf`/`enum` values, or a value of the wrong JSON type.
//! Valid answers pass through unchanged. Required-field and string-format constraints are left
//! to the harness, which already refuses or re-asks for missing answers.
//!
//! Refusal reasons name only the offered field id and what was wrong, never a submitted value
//! or an unoffered key: they travel back over the decision socket, and answers can be secret.

use serde_json::{Map, Value};

/// `Some(reason)` when `content` is not an answer the offered `params.requestedSchema` allows.
/// Only `accept` carries content; `decline`/`cancel` content is ignored by every harness.
pub(crate) fn elicitation_content_violation(
    params: &Value,
    action: &str,
    content: Option<&Value>,
) -> Option<String> {
    if action != "accept" {
        return None;
    }
    let content = match content {
        None | Some(Value::Null) => return None,
        Some(Value::Object(map)) => map,
        Some(_) => return Some("elicitation content must be an object".to_string()),
    };
    let Some(properties) = params
        .get("requestedSchema")
        .and_then(|schema| schema.get("properties"))
        .and_then(Value::as_object)
    else {
        return (!content.is_empty())
            .then(|| "elicitation offered no form fields; content must be empty".to_string());
    };
    for (key, value) in content {
        let Some(prop) = properties.get(key).and_then(Value::as_object) else {
            // The key is the client's text, not a schema id: never echoed.
            return Some("content has a field that was not offered".to_string());
        };
        if let Some(reason) = value_violation(prop, value) {
            return Some(format!("field '{key}': {reason}"));
        }
    }
    None
}

fn value_violation(prop: &Map<String, Value>, value: &Value) -> Option<String> {
    match prop.get("type").and_then(Value::as_str) {
        Some("boolean") => (!value.is_boolean()).then(|| "expected a boolean".to_string()),
        Some("integer") => {
            (!(value.is_i64() || value.is_u64())).then(|| "expected an integer".to_string())
        }
        Some("number") => (!value.is_number()).then(|| "expected a number".to_string()),
        Some("array") => {
            let Some(items) = value.as_array() else {
                return Some("expected an array".to_string());
            };
            let allowed = prop
                .get("items")
                .and_then(Value::as_object)
                .and_then(listed_choices);
            for item in items {
                let Some(text) = item.as_str() else {
                    return Some("expected an array of strings".to_string());
                };
                if allowed
                    .as_ref()
                    .is_some_and(|set| !set.iter().any(|c| c == text))
                {
                    return Some("choice was not offered".to_string());
                }
            }
            None
        }
        // `string`, or untyped: a string, and one of the listed choices when there are any.
        _ => {
            let Some(text) = value.as_str() else {
                return Some("expected a string".to_string());
            };
            listed_choices(prop)
                .filter(|set| !set.iter().any(|c| c == text))
                .map(|_| "choice was not offered".to_string())
        }
    }
}

/// The choice values a schema lists (`oneOf`/`anyOf` `const`s, or `enum`), if it lists any.
fn listed_choices(schema: &Map<String, Value>) -> Option<Vec<String>> {
    let consts = |list: &Value| -> Vec<String> {
        list.as_array()
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|e| e.get("const").and_then(Value::as_str))
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut out = Vec::new();
    for key in ["oneOf", "anyOf"] {
        if let Some(list) = schema.get(key) {
            out.extend(consts(list));
        }
    }
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        out.extend(values.iter().filter_map(Value::as_str).map(str::to_string));
    }
    (!out.is_empty()).then_some(out)
}
