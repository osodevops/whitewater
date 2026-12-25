//! Server-side schema admission enforcement for Writer appends and manual
//! StateStore mutations.
//!
//! Enforces declared `FeedSchema` (`key` and `value` `SchemaDecl`s) on the
//! write path before records enter replication:
//! - `bytes`: schema-agnostic binary (always admitted)
//! - `text`: valid UTF-8
//! - `json`: valid UTF-8 JSON (and, if an inline `definition` is provided,
//!   validated against that JSON Schema)
//! - `jsonschema`: valid UTF-8 JSON conforming to the inline JSON Schema
//!   `definition` (`type`, `required`, `properties`, `additionalProperties`,
//!   `items`, `minItems`/`maxItems`, `minLength`/`maxLength`, numeric bounds,
//!   `enum`, `const`, `allOf`/`anyOf`/`oneOf`)
//! - `avro`, `protobuf`, `custom.*`: binary wire payloads admitted at the
//!   transport boundary (schema companion / client codec owns binary framing)

use serde_json::Value;

use crate::control::{FeedSchema, SchemaDecl};

const MAX_SCHEMA_DEPTH: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaViolation {
    pub side: &'static str,
    pub format: String,
    pub detail: String,
}

impl std::fmt::Display for SchemaViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "schema violation on {} ({}): {}",
            self.side, self.format, self.detail
        )
    }
}

pub fn validate_record_against_schema(
    schema: &FeedSchema,
    key: &[u8],
    value: &[u8],
) -> Result<(), SchemaViolation> {
    if let Some(key_decl) = &schema.key {
        validate_bytes("key", key_decl, key)?;
    }
    if let Some(value_decl) = &schema.value {
        validate_bytes("value", value_decl, value)?;
    }
    Ok(())
}

pub fn validate_bytes(
    side: &'static str,
    decl: &SchemaDecl,
    bytes: &[u8],
) -> Result<(), SchemaViolation> {
    let format = decl.format.trim().to_ascii_lowercase();
    match format.as_str() {
        "" | "bytes" => Ok(()),
        "text" => {
            std::str::from_utf8(bytes).map_err(|error| SchemaViolation {
                side,
                format: decl.format.clone(),
                detail: format!("invalid UTF-8: {error}"),
            })?;
            Ok(())
        }
        "json" => {
            let parsed: Value = serde_json::from_slice(bytes).map_err(|error| SchemaViolation {
                side,
                format: decl.format.clone(),
                detail: format!("invalid JSON: {error}"),
            })?;
            if let Some(def) = decl
                .definition
                .as_deref()
                .map(str::trim)
                .filter(|d| !d.is_empty())
            {
                let schema_doc: Value =
                    serde_json::from_str(def).map_err(|error| SchemaViolation {
                        side,
                        format: decl.format.clone(),
                        detail: format!("invalid schema definition JSON: {error}"),
                    })?;
                validate_json_schema(&schema_doc, &parsed, "$", 0).map_err(|detail| {
                    SchemaViolation {
                        side,
                        format: decl.format.clone(),
                        detail,
                    }
                })?;
            }
            Ok(())
        }
        "jsonschema" => {
            let parsed: Value = serde_json::from_slice(bytes).map_err(|error| SchemaViolation {
                side,
                format: decl.format.clone(),
                detail: format!("invalid JSON: {error}"),
            })?;
            if let Some(def) = decl
                .definition
                .as_deref()
                .map(str::trim)
                .filter(|d| !d.is_empty())
            {
                let schema_doc: Value =
                    serde_json::from_str(def).map_err(|error| SchemaViolation {
                        side,
                        format: decl.format.clone(),
                        detail: format!("invalid JSON Schema definition: {error}"),
                    })?;
                validate_json_schema(&schema_doc, &parsed, "$", 0).map_err(|detail| {
                    SchemaViolation {
                        side,
                        format: decl.format.clone(),
                        detail,
                    }
                })?;
            }
            Ok(())
        }
        "avro" | "protobuf" => Ok(()),
        other if other.starts_with("custom.") => Ok(()),
        _ => Ok(()),
    }
}

fn validate_json_schema(
    schema: &Value,
    value: &Value,
    path: &str,
    depth: usize,
) -> Result<(), String> {
    if depth > MAX_SCHEMA_DEPTH {
        return Err(format!("{path}: JSON Schema nesting exceeds maximum depth"));
    }
    if let Some(allow) = schema.as_bool() {
        return if allow {
            Ok(())
        } else {
            Err(format!("{path}: value disallowed by false schema"))
        };
    }
    let Some(obj) = schema.as_object() else {
        return Err(format!("{path}: schema node must be an object or boolean"));
    };

    if let Some(type_spec) = obj.get("type") {
        if !matches_json_type(type_spec, value) {
            return Err(format!(
                "{path}: expected type {type_spec}, got {}",
                json_type_name(value)
            ));
        }
    }
    if let Some(expected) = obj.get("const") {
        if value != expected {
            return Err(format!("{path}: expected constant {expected}"));
        }
    }
    if let Some(allowed) = obj.get("enum").and_then(Value::as_array) {
        if !allowed.iter().any(|candidate| candidate == value) {
            return Err(format!("{path}: value is not in allowed enum set"));
        }
    }
    if let Some(text) = value.as_str() {
        let len = text.chars().count();
        if let Some(min) = obj.get("minLength").and_then(Value::as_u64) {
            if (len as u64) < min {
                return Err(format!("{path}: string length {len} < minLength {min}"));
            }
        }
        if let Some(max) = obj.get("maxLength").and_then(Value::as_u64) {
            if (len as u64) > max {
                return Err(format!("{path}: string length {len} > maxLength {max}"));
            }
        }
    }
    if let Some(num) = value.as_f64() {
        if let Some(min) = obj.get("minimum").and_then(Value::as_f64) {
            if num < min {
                return Err(format!("{path}: {num} < minimum {min}"));
            }
        }
        if let Some(max) = obj.get("maximum").and_then(Value::as_f64) {
            if num > max {
                return Err(format!("{path}: {num} > maximum {max}"));
            }
        }
        if let Some(min) = obj.get("exclusiveMinimum").and_then(Value::as_f64) {
            if num <= min {
                return Err(format!("{path}: {num} <= exclusiveMinimum {min}"));
            }
        }
        if let Some(max) = obj.get("exclusiveMaximum").and_then(Value::as_f64) {
            if num >= max {
                return Err(format!("{path}: {num} >= exclusiveMaximum {max}"));
            }
        }
    }
    if let Some(items) = value.as_array() {
        if let Some(min) = obj.get("minItems").and_then(Value::as_u64) {
            if (items.len() as u64) < min {
                return Err(format!(
                    "{path}: array length {} < minItems {min}",
                    items.len()
                ));
            }
        }
        if let Some(max) = obj.get("maxItems").and_then(Value::as_u64) {
            if (items.len() as u64) > max {
                return Err(format!(
                    "{path}: array length {} > maxItems {max}",
                    items.len()
                ));
            }
        }
        if let Some(item_schema) = obj.get("items") {
            for (idx, item) in items.iter().enumerate() {
                validate_json_schema(item_schema, item, &format!("{path}[{idx}]"), depth + 1)?;
            }
        }
    }
    if let Some(map) = value.as_object() {
        if let Some(required) = obj.get("required").and_then(Value::as_array) {
            for req in required {
                if let Some(prop) = req.as_str() {
                    if !map.contains_key(prop) {
                        return Err(format!("{path}: missing required property {prop:?}"));
                    }
                }
            }
        }
        let declared_props = obj.get("properties").and_then(Value::as_object);
        if let Some(props) = declared_props {
            for (prop_name, prop_schema) in props {
                if let Some(prop_val) = map.get(prop_name) {
                    validate_json_schema(
                        prop_schema,
                        prop_val,
                        &format!("{path}.{prop_name}"),
                        depth + 1,
                    )?;
                }
            }
        }
        if let Some(additional) = obj.get("additionalProperties") {
            for (prop_name, prop_val) in map {
                let is_declared = declared_props.is_some_and(|p| p.contains_key(prop_name));
                if !is_declared {
                    match additional {
                        Value::Bool(false) => {
                            return Err(format!(
                                "{path}: unexpected additional property {prop_name:?}"
                            ));
                        }
                        Value::Bool(true) => {}
                        sub => validate_json_schema(
                            sub,
                            prop_val,
                            &format!("{path}.{prop_name}"),
                            depth + 1,
                        )?,
                    }
                }
            }
        }
    }
    if let Some(all_of) = obj.get("allOf").and_then(Value::as_array) {
        for sub in all_of {
            validate_json_schema(sub, value, path, depth + 1)?;
        }
    }
    if let Some(any_of) = obj.get("anyOf").and_then(Value::as_array) {
        if !any_of
            .iter()
            .any(|sub| validate_json_schema(sub, value, path, depth + 1).is_ok())
        {
            return Err(format!("{path}: value did not match anyOf schema branch"));
        }
    }
    if let Some(one_of) = obj.get("oneOf").and_then(Value::as_array) {
        let matches = one_of
            .iter()
            .filter(|sub| validate_json_schema(sub, value, path, depth + 1).is_ok())
            .count();
        if matches != 1 {
            return Err(format!(
                "{path}: expected exactly 1 oneOf match, matched {matches}"
            ));
        }
    }
    Ok(())
}

fn matches_json_type(spec: &Value, value: &Value) -> bool {
    match spec {
        Value::String(name) => matches_single_type(name, value),
        Value::Array(names) => names
            .iter()
            .filter_map(Value::as_str)
            .any(|name| matches_single_type(name, value)),
        _ => true,
    }
}

fn matches_single_type(name: &str, value: &Value) -> bool {
    match name {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        "string" => value.is_string(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        "number" => value.is_number(),
        "integer" => {
            value.is_i64()
                || value.is_u64()
                || value
                    .as_f64()
                    .is_some_and(|n| n.is_finite() && n.fract() == 0.0)
        }
        _ => true,
    }
}

fn json_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_text_json_and_jsonschema_rules() {
        let schema = FeedSchema {
            key: Some(SchemaDecl {
                format: "text".to_owned(),
                subject: None,
                definition: None,
            }),
            value: Some(SchemaDecl {
                format: "jsonschema".to_owned(),
                subject: Some("order-v1".to_owned()),
                definition: Some(
                    r#"{
                        "type": "object",
                        "required": ["order_id", "amount"],
                        "additionalProperties": false,
                        "properties": {
                            "order_id": { "type": "string", "minLength": 2 },
                            "amount": { "type": "number", "minimum": 0 },
                            "currency": { "enum": ["EUR", "USD"] }
                        }
                    }"#
                    .to_owned(),
                ),
            }),
        };

        assert!(validate_record_against_schema(
            &schema,
            b"ord-1",
            br#"{"order_id":"o1","amount":42.5,"currency":"EUR"}"#
        )
        .is_ok());

        // Invalid UTF-8 key fails text schema.
        let err = validate_record_against_schema(
            &schema,
            &[0xff, 0xfe],
            br#"{"order_id":"o1","amount":1}"#,
        )
        .unwrap_err();
        assert_eq!(err.side, "key");

        // Missing required property fails.
        assert!(validate_record_against_schema(&schema, b"k", br#"{"order_id":"o1"}"#).is_err());
        // Wrong type fails.
        assert!(validate_record_against_schema(
            &schema,
            b"k",
            br#"{"order_id":"o1","amount":"forty"}"#
        )
        .is_err());
        // Negative number violates minimum.
        assert!(
            validate_record_against_schema(&schema, b"k", br#"{"order_id":"o1","amount":-1}"#)
                .is_err()
        );
        // Disallowed enum fails.
        assert!(validate_record_against_schema(
            &schema,
            b"k",
            br#"{"order_id":"o1","amount":10,"currency":"GBP"}"#
        )
        .is_err());
        // Unexpected additional property fails.
        assert!(validate_record_against_schema(
            &schema,
            b"k",
            br#"{"order_id":"o1","amount":10,"extra":true}"#
        )
        .is_err());
        // Non-JSON payload fails.
        assert!(validate_record_against_schema(&schema, b"k", b"not json").is_err());
    }
}
