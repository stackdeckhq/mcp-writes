use std::collections::BTreeMap;

use crate::error::{ErrorCode, WriteSafetyError};
use crate::sha256::sha256_hex;

pub(crate) const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;
const MAX_DEPTH: usize = 128;

/// Minimal JSON value representation with zero external dependencies.
/// `BTreeMap<String, JsonValue>` preserves ascending Unicode code-point order
/// because Rust `String` ordering compares UTF-8 bytes, which matches code-point order.
#[derive(Debug, Clone, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

impl JsonValue {
    pub fn as_object(&self) -> Option<&BTreeMap<String, JsonValue>> {
        match self {
            JsonValue::Object(map) => Some(map),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[JsonValue]> {
        match self {
            JsonValue::Array(items) => Some(items),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            JsonValue::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            JsonValue::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            JsonValue::Int(n) => Some(*n),
            _ => None,
        }
    }
}

fn write_escaped_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn exact_midpoint(value: f64, odd_decimal: u64, power: i32) -> bool {
    let bits = value.to_bits();
    let biased_exponent = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1 << 52) - 1);
    let (significand, exponent) = if biased_exponent == 0 {
        (fraction, -1074)
    } else {
        (fraction | (1 << 52), biased_exponent - 1075)
    };
    let trailing = significand.trailing_zeros();
    // A midpoint is odd_decimal * 5^power * 2^(power - 1).
    // Strip powers of two first, then compare the remaining odd factors.
    if exponent + trailing as i32 != power - 1 {
        return false;
    }
    let odd_binary = significand >> trailing;
    let Some(five) = 5_u64.checked_pow(power.unsigned_abs()) else {
        return false;
    };
    if power >= 0 {
        odd_decimal.checked_mul(five) == Some(odd_binary)
    } else {
        odd_binary.checked_mul(five) == Some(odd_decimal)
    }
}

fn write_float(value: f64, out: &mut String) {
    use std::fmt::Write as _;
    if value == 0.0 {
        out.push('0');
        return;
    }
    if value.is_sign_negative() {
        out.push('-');
    }
    let value = value.abs();
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific.split_once('e').expect("scientific notation");
    let exponent = exponent.parse::<i32>().expect("decimal exponent");
    let mut digits = mantissa.replace('.', "");
    let coefficient = digits.parse::<u64>().expect("shortest binary64 significand");
    let power = exponent + 1 - digits.len() as i32;
    // Rust's formatter can choose the larger decimal at an exact tie.
    // ECMAScript chooses the decimal with an even significand.
    if coefficient % 2 != 0 {
        if exact_midpoint(value, 2 * coefficient - 1, power) {
            digits = (coefficient - 1).to_string();
        } else if exact_midpoint(value, 2 * coefficient + 1, power) {
            digits = (coefficient + 1).to_string();
        }
    }
    let point = power + digits.len() as i32;
    let digits = digits.trim_end_matches('0');
    if (1..=21).contains(&point) {
        let point = point as usize;
        if point >= digits.len() {
            out.push_str(digits);
            out.push_str(&"0".repeat(point - digits.len()));
        } else {
            out.push_str(&digits[..point]);
            out.push('.');
            out.push_str(&digits[point..]);
        }
    } else if (-5..=0).contains(&point) {
        out.push_str("0.");
        out.push_str(&"0".repeat((-point) as usize));
        out.push_str(digits);
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        write!(out, "e{:+}", point - 1).expect("write to String");
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Limits {
    bytes: usize,
    nodes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self { bytes: 16 * 1024 * 1024, nodes: 1_000_000 }
    }
}

impl Limits {
    pub(crate) fn new(bytes: usize, nodes: usize) -> Result<Self, WriteSafetyError> {
        if bytes == 0 || nodes == 0 {
            return Err(WriteSafetyError::new(ErrorCode::Validation, "JSON limits must be positive."));
        }
        Ok(Self { bytes, nodes })
    }

    fn check(&self, size: usize) -> Result<(), WriteSafetyError> {
        if size > self.bytes {
            return Err(WriteSafetyError::new(ErrorCode::Validation, "JSON exceeds the byte limit."));
        }
        Ok(())
    }

    fn write(self, value: &JsonValue, out: &mut String) -> Result<(), WriteSafetyError> {
        let mut budget = self;
        budget.bytes = budget.bytes.saturating_add(out.len());
        write_canonical(value, out, 0, &mut budget)
    }

    pub(crate) fn validate(self, value: &JsonValue) -> Result<(), WriteSafetyError> {
        self.write(value, &mut String::new())
    }
}

fn write_canonical(value: &JsonValue, out: &mut String, depth: usize, budget: &mut Limits) -> Result<(), WriteSafetyError> {
    budget.nodes = budget.nodes.checked_sub(1)
        .ok_or_else(|| WriteSafetyError::new(ErrorCode::Validation, "JSON exceeds the node limit."))?;
    budget.check(out.len())?;
    if depth >= MAX_DEPTH && matches!(value, JsonValue::Array(_) | JsonValue::Object(_)) {
        return Err(WriteSafetyError::new(ErrorCode::Validation, "JSON nested too deeply."));
    }
    match value {
        JsonValue::Null => out.push_str("null"),
        JsonValue::Bool(true) => out.push_str("true"),
        JsonValue::Bool(false) => out.push_str("false"),
        JsonValue::Int(n) => {
            if !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(n) {
                return Err(WriteSafetyError::new(ErrorCode::Validation, "JSON integer is outside the safe range."));
            }
            out.push_str(&n.to_string());
        }
        JsonValue::Float(f) => {
            if !f.is_finite() {
                return Err(WriteSafetyError::new(
                    ErrorCode::Validation,
                    "Write input must contain only finite JSON numbers.",
                ));
            }
            write_float(*f, out);
        }
        JsonValue::String(s) => {
            budget.check(out.len().saturating_add(s.len()))?;
            write_escaped_string(s, out);
        }
        JsonValue::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical(item, out, depth + 1, budget)?;
            }
            out.push(']');
        }
        JsonValue::Object(map) => {
            out.push('{');
            for (idx, (k, v)) in map.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                budget.check(out.len().saturating_add(k.len()))?;
                write_escaped_string(k, out);
                out.push(':');
                write_canonical(v, out, depth + 1, budget)?;
            }
            out.push('}');
        }
    }
    budget.check(out.len())
}

/// Serialize any `JsonValue` to deterministic canonical JSON matching SPEC.md section 3.
pub fn canonical_json(value: &JsonValue) -> Result<String, WriteSafetyError> {
    let mut out = String::new();
    Limits::default().write(value, &mut out)?;
    Ok(out)
}

/// Build the canonical binding envelope JSON for `(operation, scope, input)`.
pub fn canonical_binding_json(
    operation: &str,
    scope: &str,
    input: &JsonValue,
) -> Result<String, WriteSafetyError> {
    canonical_binding_json_with_context(operation, scope, input, None)
}

/// Build the canonical binding envelope with optional server-supplied context.
/// Use `None` to omit the field and `Some(&JsonValue::Null)` to bind JSON null.
pub fn canonical_binding_json_with_context(
    operation: &str,
    scope: &str,
    input: &JsonValue,
    binding_context: Option<&JsonValue>,
) -> Result<String, WriteSafetyError> {
    binding_with_limits(operation, scope, input, binding_context, Limits::default())
}

pub(crate) fn binding_with_limits(
    operation: &str, scope: &str, input: &JsonValue, binding_context: Option<&JsonValue>, limits: Limits,
) -> Result<String, WriteSafetyError> {
    let mut out = String::from("{");
    if let Some(context) = binding_context {
        out.push_str("\"bindingContext\":");
        limits.write(context, &mut out)?;
        out.push(',');
    }
    out.push_str("\"input\":");
    limits.write(input, &mut out)?;
    out.push_str(",\"operation\":");
    write_escaped_string(operation, &mut out);
    out.push_str(",\"scope\":");
    write_escaped_string(scope, &mut out);
    out.push_str(",\"version\":1}");
    Ok(out)
}

/// Compute the 64-character lowercase SHA-256 hex digest of the canonical write binding.
pub fn canonical_hash(
    operation: &str,
    scope: &str,
    input: &JsonValue,
) -> Result<String, WriteSafetyError> {
    canonical_hash_with_context(operation, scope, input, None)
}

/// Compute the SHA-256 digest of the canonical write binding with optional context.
pub fn canonical_hash_with_context(
    operation: &str,
    scope: &str,
    input: &JsonValue,
    binding_context: Option<&JsonValue>,
) -> Result<String, WriteSafetyError> {
    let payload = canonical_binding_json_with_context(operation, scope, input, binding_context)?;
    Ok(sha256_hex(payload.as_bytes()))
}

struct Parser<'a> {
    text: &'a str,
    pos: usize,
}

impl<'a> Parser<'a> {
    fn skip_ws(&mut self) {
        while self.pos < self.text.len() {
            match self.text.as_bytes()[self.pos] {
                b' ' | b'\t' | b'\r' | b'\n' => self.pos += 1,
                _ => break,
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.pos).copied()
    }

    fn parse_value(&mut self, depth: usize) -> Result<JsonValue, WriteSafetyError> {
        self.skip_ws();
        match self.peek() {
            Some(b'[' | b'{') if depth >= MAX_DEPTH => {
                Err(WriteSafetyError::new(ErrorCode::Validation, "JSON nested too deeply."))
            }
            Some(b'n') => self.parse_literal(b"null", JsonValue::Null),
            Some(b't') => self.parse_literal(b"true", JsonValue::Bool(true)),
            Some(b'f') => self.parse_literal(b"false", JsonValue::Bool(false)),
            Some(b'"') => self.parse_string().map(JsonValue::String),
            Some(b'[') => self.parse_array(depth),
            Some(b'{') => self.parse_object(depth),
            Some(b'-') | Some(b'0'..=b'9') => self.parse_number(),
            _ => Err(WriteSafetyError::new(ErrorCode::Validation, "Invalid JSON value.")),
        }
    }

    fn parse_literal(&mut self, expected: &[u8], value: JsonValue) -> Result<JsonValue, WriteSafetyError> {
        if self.text.as_bytes()[self.pos..].starts_with(expected) {
            self.pos += expected.len();
            Ok(value)
        } else {
            Err(WriteSafetyError::new(ErrorCode::Validation, "Invalid JSON literal."))
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, WriteSafetyError> {
        let hex = self.text.get(self.pos..self.pos + 4)
            .filter(|hex| hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .ok_or_else(|| WriteSafetyError::new(ErrorCode::Validation, "Invalid unicode escape."))?;
        let val = u16::from_str_radix(hex, 16).expect("four hex digits");
        self.pos += 4;
        Ok(val)
    }

    fn parse_string(&mut self) -> Result<String, WriteSafetyError> {
        self.pos += 1; // opening quote
        let mut out = String::new();
        while let Some(b) = self.peek() {
            if b == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            if b == b'\\' {
                self.pos += 1;
                let esc = self
                    .peek()
                    .ok_or_else(|| WriteSafetyError::new(ErrorCode::Validation, "Unterminated escape."))?;
                self.pos += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{08}'),
                    b'f' => out.push('\u{0C}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        let code = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&code) {
                            if !self.text.as_bytes()[self.pos..].starts_with(b"\\u") {
                                return Err(WriteSafetyError::new(
                                    ErrorCode::Validation,
                                    "Unpaired high surrogate.",
                                ));
                            }
                            self.pos += 2;
                            let low = self.parse_hex4()?;
                            if !(0xDC00..=0xDFFF).contains(&low) {
                                return Err(WriteSafetyError::new(
                                    ErrorCode::Validation,
                                    "Invalid low surrogate.",
                                ));
                            }
                            let cp = 0x10000 + (((code as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                            let ch = char::from_u32(cp).ok_or_else(|| {
                                WriteSafetyError::new(ErrorCode::Validation, "Invalid unicode scalar.")
                            })?;
                            out.push(ch);
                        } else {
                            let ch = char::from_u32(code as u32).ok_or_else(|| {
                                WriteSafetyError::new(ErrorCode::Validation, "Invalid unicode scalar.")
                            })?;
                            out.push(ch);
                        }
                    }
                    _ => return Err(WriteSafetyError::new(ErrorCode::Validation, "Unknown JSON escape.")),
                }
            } else {
                if b < 0x20 {
                    return Err(WriteSafetyError::new(ErrorCode::Validation, "Unescaped control character."));
                }
                let ch = self.text[self.pos..]
                    .chars()
                    .next()
                    .ok_or_else(|| WriteSafetyError::new(ErrorCode::Validation, "Unterminated string."))?;
                out.push(ch);
                self.pos += ch.len_utf8();
            }
        }
        Err(WriteSafetyError::new(ErrorCode::Validation, "Unterminated JSON string."))
    }

    fn parse_number(&mut self) -> Result<JsonValue, WriteSafetyError> {
        let invalid = || WriteSafetyError::new(ErrorCode::Validation, "Invalid JSON number.");
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
                    return Err(invalid());
                }
            }
            Some(b'1'..=b'9') => self.consume_digits(),
            _ => return Err(invalid()),
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
                return Err(invalid());
            }
            self.consume_digits();
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
                return Err(invalid());
            }
            self.consume_digits();
        }
        let slice = &self.text[start..self.pos];
        if !is_float {
            if let Some(integer) = slice.parse::<i64>().ok()
                .filter(|n| (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(n))
            {
                return Ok(JsonValue::Int(integer));
            }
        }
        let f = slice
            .parse::<f64>()
            .map_err(|_| WriteSafetyError::new(ErrorCode::Validation, "Invalid JSON number."))?;
        if !f.is_finite() {
            return Err(WriteSafetyError::new(ErrorCode::Validation, "Non-finite JSON number."));
        }
        Ok(JsonValue::Float(f))
    }

    fn consume_digits(&mut self) {
        while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
            self.pos += 1;
        }
    }

    fn parse_array(&mut self, depth: usize) -> Result<JsonValue, WriteSafetyError> {
        self.pos += 1; // '['
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            items.push(self.parse_value(depth + 1)?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(JsonValue::Array(items));
                }
                _ => return Err(WriteSafetyError::new(ErrorCode::Validation, "Expected ',' or ']'.")),
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<JsonValue, WriteSafetyError> {
        self.pos += 1; // '{'
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonValue::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(WriteSafetyError::new(ErrorCode::Validation, "Expected object key string."));
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(WriteSafetyError::new(ErrorCode::Validation, "Expected ':' after key."));
            }
            self.pos += 1;
            let value = self.parse_value(depth + 1)?;
            map.insert(key, value);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(JsonValue::Object(map));
                }
                _ => return Err(WriteSafetyError::new(ErrorCode::Validation, "Expected ',' or '}'.")),
            }
        }
    }
}

/// Parse a JSON string into a `JsonValue`.
pub fn parse_json(text: &str) -> Result<JsonValue, WriteSafetyError> {
    let mut parser = Parser {
        text,
        pos: 0,
    };
    let value = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.text.len() {
        return Err(WriteSafetyError::new(ErrorCode::Validation, "Trailing characters after JSON."));
    }
    Ok(value)
}
