//! Lossless stable ACP v1 data boundary, independent of the native SDK.
//!
//! The unmodified schema is pinned to upstream `schema-v1.25.0`; see
//! `sdk/fixtures/acp-v1/provenance.json`. Parsing does not advertise a capability,
//! run a method, choose a provider, or produce a response to a notification.
//! Known methods validate against their specific upstream definitions: the
//! upstream root alone admits arbitrary extension payloads.
//!
//! Messages are immutable, retain raw JSON and arbitrary-precision values, and
//! preserve ordered content and absent/null patch semantics. They intentionally
//! have no typeshare annotation: a JavaScript `number` mirror would be lossy.
//! Consumers must parse wire text here, not first decode it through JS Number.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};

use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::Deserializer;
use serde_json::{value::RawValue, Value};

pub const ACP_PROTOCOL_VERSION: u16 = 1;
pub const ACP_V1_SCHEMA: &str = include_str!("../schema/acp-v1/schema.json");
pub const ACP_V1_SCHEMA_SHA256: &str =
    "4bcd1d2051ff7ed379bd9b234fb9b09c5ab9245478698e9fab805bd9b52a33a6";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcpMessageKind {
    Request,
    Response,
    Notification,
}

/// Stable schema content discriminants, not native backend capabilities.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AcpContentKind {
    Text,
    Image,
    Audio,
    ResourceLink,
    Resource,
}

/// Immutable ordered prompt content retaining the complete admitted source message.
/// No flattening, resource resolution, or native SDK conversion occurs here.
///
/// Like [`AcpMessage`], this type deliberately cannot use generic serialization.
///
/// ```compile_fail
/// use nexus_contracts::acp::AcpPromptContent;
/// fn serialize(content: AcpPromptContent) { let _ = serde_json::to_value(content); }
/// ```
#[derive(Clone)]
pub struct AcpPromptContent {
    message: Arc<AcpMessage>,
}

impl fmt::Debug for AcpPromptContent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcpPromptContent")
            .field("blocks", &self.blocks().len())
            .finish_non_exhaustive()
    }
}

impl TryFrom<AcpMessage> for AcpPromptContent {
    type Error = AcpValidationError;

    fn try_from(message: AcpMessage) -> Result<Self, Self::Error> {
        if message.kind() != AcpMessageKind::Request || message.method() != Some("session/prompt") {
            return Err(AcpValidationError::InvalidEnvelope);
        }
        Ok(Self {
            message: Arc::new(message),
        })
    }
}

impl AcpPromptContent {
    pub fn message(&self) -> &AcpMessage {
        &self.message
    }

    pub fn session_id(&self) -> &str {
        self.message.value()["params"]["sessionId"]
            .as_str()
            .expect("admitted prompt session")
    }

    pub fn blocks(&self) -> impl ExactSizeIterator<Item = AcpContentBlock<'_>> + '_ {
        self.message.value()["params"]["prompt"]
            .as_array()
            .expect("admitted prompt content")
            .iter()
            .map(|value| AcpContentBlock { value })
    }
}

/// Borrowed typed block; fields and optional metadata remain lossless and immutable.
#[derive(Clone, Copy)]
pub struct AcpContentBlock<'a> {
    value: &'a Value,
}

impl AcpContentBlock<'_> {
    pub fn kind(&self) -> AcpContentKind {
        match self.value["type"].as_str().expect("admitted content type") {
            "text" => AcpContentKind::Text,
            "image" => AcpContentKind::Image,
            "audio" => AcpContentKind::Audio,
            "resource_link" => AcpContentKind::ResourceLink,
            "resource" => AcpContentKind::Resource,
            _ => unreachable!("pinned stable content schema"),
        }
    }

    pub fn value(&self) -> &Value {
        self.value
    }
}

impl fmt::Debug for AcpContentBlock<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcpContentBlock")
            .field("kind", &self.kind())
            .finish_non_exhaustive()
    }
}

/// Sanitized admission failures. Never include native content or offending JSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcpValidationError {
    UnsupportedVersion(u16),
    InvalidJson,
    InvalidEnvelope,
    InvalidSchema { definition: String },
    ResponseMismatch,
}

impl fmt::Display for AcpValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion(version) => write!(f, "unsupported ACP version {version}"),
            Self::InvalidJson => f.write_str("invalid JSON or duplicate object member"),
            Self::InvalidEnvelope => f.write_str("invalid ACP envelope"),
            Self::InvalidSchema { definition } => write!(f, "invalid ACP {definition} shape"),
            Self::ResponseMismatch => f.write_str("ACP response does not match request"),
        }
    }
}

impl std::error::Error for AcpValidationError {}

/// An admitted single v1 message. No public mutation can bypass admission.
///
/// Use `raw_json()` for exact transport and `value()` for structured reads.
/// Generic serde serialization is deliberately unavailable: serializers that
/// reparse RawValue may confuse ordinary objects with serde's private tokens.
///
/// ```compile_fail
/// use nexus_contracts::acp::AcpMessage;
/// let message = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","method":"_event"}"#).unwrap();
/// let _ = serde_json::to_value(message); // AcpMessage intentionally is not Serialize.
/// ```
#[derive(Clone)]
pub struct AcpMessage {
    raw: Box<RawValue>,
    value: Value,
    kind: AcpMessageKind,
}

// Debug must not leak prompts, resources, image/audio data, or error payloads.
impl fmt::Debug for AcpMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcpMessage")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl AcpMessage {
    pub fn parse(version: u16, wire: &str) -> Result<Self, AcpValidationError> {
        if version != ACP_PROTOCOL_VERSION {
            return Err(AcpValidationError::UnsupportedVersion(version));
        }
        let raw: Box<RawValue> =
            serde_json::from_str(wire).map_err(|_| AcpValidationError::InvalidJson)?;
        let value = decode_unique(raw.get(), 0).map_err(|_| AcpValidationError::InvalidJson)?;
        let object = value
            .as_object()
            .ok_or(AcpValidationError::InvalidEnvelope)?;
        if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            return Err(AcpValidationError::InvalidEnvelope);
        }
        if let Some(id) = object.get("id") {
            validate_definition("RequestId", id)?;
        }
        let has_method = object.contains_key("method");
        let has_result = object.contains_key("result");
        let has_error = object.contains_key("error");
        let kind = if has_method {
            if has_result || has_error {
                return Err(AcpValidationError::InvalidEnvelope);
            }
            let method = object["method"]
                .as_str()
                .ok_or(AcpValidationError::InvalidEnvelope)?;
            let is_request = object.contains_key("id");
            let schemas = catalog().methods.get(method);
            if let Some(schemas) = schemas {
                let definition = if is_request {
                    schemas.request.as_deref()
                } else {
                    schemas.notification.as_deref()
                }
                .ok_or(AcpValidationError::InvalidEnvelope)?;
                validate_definition(definition, object.get("params").unwrap_or(&Value::Null))?;
            }
            if is_request {
                AcpMessageKind::Request
            } else {
                AcpMessageKind::Notification
            }
        } else {
            if !object.contains_key("id")
                || has_result == has_error
                || object.contains_key("params")
            {
                return Err(AcpValidationError::InvalidEnvelope);
            }
            if has_error {
                validate_definition("Error", &object["error"])?;
                validate_definition("ErrorCode", &object["error"]["code"])?;
            }
            // Results cannot be method-validated without their originating request.
            AcpMessageKind::Response
        };
        Ok(Self { raw, value, kind })
    }

    pub fn kind(&self) -> AcpMessageKind {
        self.kind
    }

    /// Exact parsed value, never converted through a floating-point number.
    pub fn value(&self) -> &Value {
        &self.value
    }

    /// Original JSON token stream, excluding surrounding transport whitespace.
    pub fn raw_json(&self) -> &str {
        self.raw.get()
    }

    pub fn method(&self) -> Option<&str> {
        self.value.get("method").and_then(Value::as_str)
    }

    /// None means absent; Some(Null) is an explicit, valid request/response ID.
    pub fn id(&self) -> Option<&Value> {
        self.value.get("id")
    }

    /// Validate correlation and the method-specific result before consumption,
    /// including permission selections against this request's offered options.
    /// Neither this operation nor parsing fabricates a notification response.
    pub fn validate_response_to(&self, request: &Self) -> Result<(), AcpValidationError> {
        if self.kind != AcpMessageKind::Response || request.kind != AcpMessageKind::Request {
            return Err(AcpValidationError::ResponseMismatch);
        }
        // JSON Schema const uses exact numeric equality with arbitrary-precision
        // enabled, including integer spellings -0 / 0.0 / 0e0. No f64 conversion.
        let equal_id = jsonschema::validator_for(
            &serde_json::json!({ "const": request.id().expect("request id") }),
        )
        .expect("local constant schema");
        if !equal_id.is_valid(self.id().expect("response id")) {
            return Err(AcpValidationError::ResponseMismatch);
        }
        if let Some(result) = self.value.get("result") {
            let schema = catalog()
                .methods
                .get(request.method().expect("request method"))
                .and_then(|method| method.response.as_deref());
            if let Some(definition) = schema {
                validate_definition(definition, result)?;
            }
            if request.method() == Some("session/request_permission")
                && result["outcome"]["outcome"].as_str() == Some("selected")
            {
                let selected = result["outcome"]["optionId"].as_str();
                let offered =
                    request.value["params"]["options"]
                        .as_array()
                        .is_some_and(|options| {
                            options.iter().any(|option| {
                                selected.is_some() && option["optionId"].as_str() == selected
                            })
                        });
                if !offered {
                    return Err(AcpValidationError::ResponseMismatch);
                }
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct MethodSchemas {
    request: Option<String>,
    response: Option<String>,
    notification: Option<String>,
}

struct SchemaCatalog {
    validation_schema: Value,
    methods: BTreeMap<String, MethodSchemas>,
    validators: Mutex<BTreeMap<String, Arc<jsonschema::Validator>>>,
}

fn catalog() -> &'static SchemaCatalog {
    static CATALOG: OnceLock<SchemaCatalog> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let schema: Value = serde_json::from_str(ACP_V1_SCHEMA).expect("pinned schema JSON");
        // Guard the bundled-only invariant even if a future schema pin changes.
        assert_local_references(&schema);
        let mut methods = BTreeMap::<String, MethodSchemas>::new();
        for (name, definition) in schema["$defs"].as_object().expect("schema definitions") {
            let Some(method) = definition.get("x-method").and_then(Value::as_str) else {
                continue;
            };
            let entry = methods.entry(method.to_owned()).or_default();
            if name.ends_with("Request") {
                entry.request = Some(name.clone());
            } else if name.ends_with("Response") {
                entry.response = Some(name.clone());
            } else if name.ends_with("Notification") {
                entry.notification = Some(name.clone());
            }
        }
        // Overlay a validation-only copy. Canonical schema bytes and their
        // provenance hash remain untouched. Numeric widths are ACP wire types;
        // arbitrary extension numbers and URI/double annotations are untouched.
        let mut validation_schema = schema.clone();
        overlay_integer_formats(&mut validation_schema);
        SchemaCatalog {
            validation_schema,
            methods,
            validators: Mutex::new(BTreeMap::new()),
        }
    })
}

fn overlay_integer_formats(schema: &mut Value) {
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    let bounds = match object.get("format").and_then(Value::as_str) {
        Some("uint16") => Some(serde_json::json!({"minimum": 0, "maximum": u16::MAX})),
        Some("uint32") => Some(serde_json::json!({"minimum": 0, "maximum": u32::MAX})),
        Some("uint64") => Some(serde_json::json!({"minimum": 0, "maximum": u64::MAX})),
        Some("int32") => Some(serde_json::json!({"minimum": i32::MIN, "maximum": i32::MAX})),
        Some("int64") => Some(serde_json::json!({"minimum": i64::MIN, "maximum": i64::MAX})),
        _ => None,
    };
    if let Some(bounds) = bounds {
        object
            .entry("allOf")
            .or_insert_with(|| serde_json::json!([]))
            .as_array_mut()
            .expect("pinned schema allOf array")
            .push(bounds);
    }
    // Walk schema-bearing keywords only. Never reinterpret defaults, examples,
    // metadata, or extension data that happen to contain a "format" key.
    for keyword in [
        "$defs",
        "definitions",
        "properties",
        "patternProperties",
        "dependentSchemas",
    ] {
        if let Some(children) = object.get_mut(keyword).and_then(Value::as_object_mut) {
            for child in children.values_mut() {
                overlay_integer_formats(child);
            }
        }
    }
    for keyword in ["allOf", "anyOf", "oneOf", "prefixItems"] {
        if let Some(children) = object.get_mut(keyword).and_then(Value::as_array_mut) {
            for child in children {
                overlay_integer_formats(child);
            }
        }
    }
    for keyword in [
        "items",
        "contains",
        "additionalProperties",
        "unevaluatedProperties",
        "unevaluatedItems",
        "propertyNames",
        "not",
        "if",
        "then",
        "else",
    ] {
        if let Some(child) = object.get_mut(keyword) {
            overlay_integer_formats(child);
        }
    }
}

fn assert_local_references(value: &Value) {
    match value {
        Value::Object(object) => {
            if let Some(reference) = object.get("$ref").and_then(Value::as_str) {
                assert!(
                    reference.starts_with("#/"),
                    "ACP schema requires a nonlocal reference"
                );
            }
            for child in object.values() {
                assert_local_references(child);
            }
        }
        Value::Array(array) => {
            for child in array {
                assert_local_references(child);
            }
        }
        _ => {}
    }
}

fn validate_definition(definition: &str, value: &Value) -> Result<(), AcpValidationError> {
    let catalog = catalog();
    let validator = {
        let mut validators = catalog.validators.lock().expect("schema cache mutex");
        validators
            .entry(definition.to_owned())
            .or_insert_with(|| {
                let schema = serde_json::json!({
                    "$schema": catalog.validation_schema["$schema"],
                    "$defs": catalog.validation_schema["$defs"],
                    "$ref": format!("#/$defs/{definition}")
                });
                // default-features=false disables HTTP/file retrieval; all refs
                // were checked local above. Formats retain upstream annotation
                // semantics; x-deserialize-* never permits malformed shapes here.
                Arc::new(jsonschema::validator_for(&schema).expect("pinned ACP definition"))
            })
            .clone()
    };
    if validator.is_valid(value) {
        Ok(())
    } else {
        Err(AcpValidationError::InvalidSchema {
            definition: definition.to_owned(),
        })
    }
}

/// Decode objects explicitly, rather than through Value's special map visitor:
/// ordinary JSON keys named like serde's private number/raw tokens must remain
/// ordinary keys. Inspect duplicates before a map can overwrite them.
fn decode_unique(wire: &str, depth: usize) -> Result<Value, String> {
    if depth > 128 {
        return Err("JSON nesting".into());
    }
    match wire.trim_start().as_bytes().first() {
        Some(b'{') => {
            struct ObjectVisitor(usize);
            impl<'de> Visitor<'de> for ObjectVisitor {
                type Value = Value;
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("JSON object")
                }
                fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Value, M::Error> {
                    let mut object = serde_json::Map::new();
                    while let Some(key) = map.next_key::<String>()? {
                        if object.contains_key(&key) {
                            return Err(serde::de::Error::custom("duplicate object member"));
                        }
                        let raw = map.next_value::<Box<RawValue>>()?;
                        let value = decode_unique(raw.get(), self.0 + 1)
                            .map_err(serde::de::Error::custom)?;
                        object.insert(key, value);
                    }
                    Ok(Value::Object(object))
                }
            }
            let mut deserializer = serde_json::Deserializer::from_str(wire);
            let value = deserializer
                .deserialize_map(ObjectVisitor(depth))
                .map_err(|_| "JSON object".to_owned())?;
            deserializer.end().map_err(|_| "JSON object".to_owned())?;
            Ok(value)
        }
        Some(b'[') => {
            struct ArrayVisitor(usize);
            impl<'de> Visitor<'de> for ArrayVisitor {
                type Value = Value;
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("JSON array")
                }
                fn visit_seq<S: SeqAccess<'de>>(self, mut sequence: S) -> Result<Value, S::Error> {
                    let mut array = Vec::new();
                    while let Some(raw) = sequence.next_element::<Box<RawValue>>()? {
                        array.push(
                            decode_unique(raw.get(), self.0 + 1)
                                .map_err(serde::de::Error::custom)?,
                        );
                    }
                    Ok(Value::Array(array))
                }
            }
            let mut deserializer = serde_json::Deserializer::from_str(wire);
            let value = deserializer
                .deserialize_seq(ArrayVisitor(depth))
                .map_err(|_| "JSON array".to_owned())?;
            deserializer.end().map_err(|_| "JSON array".to_owned())?;
            Ok(value)
        }
        _ => serde_json::from_str(wire).map_err(|_| "JSON primitive".to_owned()),
    }
}
