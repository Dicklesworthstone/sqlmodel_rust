//! PostgreSQL array text I/O for the driver's Bind and DataRow messages.

use sqlmodel_core::{Error, Value, error::TypeError};

use super::{Format, decode_value, encode_value, oid};

// PostgreSQL MAXDIM, also bounds recursion when reading nested array values.
const MAX_DIMENSIONS: usize = 6;

fn array_error(reason: &'static str) -> Error {
    Error::Type(TypeError {
        expected: "PostgreSQL array",
        actual: reason.into(),
        column: None,
        rust_type: None,
    })
}

pub(super) fn encode(values: &[Value]) -> Result<(Vec<u8>, u32), Error> {
    let mut out = Vec::new();
    let mut element_oid = None;
    write_level(values, 1, &mut element_oid, &mut out)?;
    // An empty or all-NULL Value carries no element type. Parse OID zero lets
    // PostgreSQL infer the array type from the column, operator, or SQL cast.
    Ok((out, element_oid.and_then(oid::array_oid).unwrap_or(0)))
}

fn write_level(
    values: &[Value],
    depth: usize,
    element_oid: &mut Option<u32>,
    out: &mut Vec<u8>,
) -> Result<Vec<usize>, Error> {
    if depth > MAX_DIMENSIONS {
        return Err(array_error("too many array dimensions"));
    }
    if depth > 1 && values.is_empty() {
        return Err(array_error("an empty subarray has no representable extent"));
    }
    out.push(b'{');
    let mut child_shape = None;
    for (index, value) in values.iter().enumerate() {
        if index != 0 {
            out.push(b',');
        }
        let shape = match value {
            Value::Array(items) => write_level(items, depth + 1, element_oid, out)?,
            Value::Default => return Err(array_error("DEFAULT is not an array element")),
            Value::Null => {
                out.extend_from_slice(b"NULL");
                Vec::new()
            }
            scalar => {
                let (bytes, scalar_oid) = encode_value(scalar, Format::Text)?;
                if element_oid.is_some_and(|oid| oid != scalar_oid) {
                    return Err(array_error("array elements have different SQL types"));
                }
                *element_oid = Some(scalar_oid);
                out.push(b'"');
                for byte in bytes {
                    if matches!(byte, b'"' | b'\\') {
                        out.push(b'\\');
                    }
                    out.push(byte);
                }
                out.push(b'"');
                Vec::new()
            }
        };
        record_shape(&mut child_shape, shape)?;
    }
    out.push(b'}');
    Ok(level_shape(values.len(), child_shape))
}

fn record_shape(expected: &mut Option<Vec<usize>>, shape: Vec<usize>) -> Result<(), Error> {
    match expected {
        Some(previous) if *previous != shape => Err(array_error("ragged array dimensions")),
        Some(_) => Ok(()),
        None => {
            *expected = Some(shape);
            Ok(())
        }
    }
}

fn level_shape(length: usize, child: Option<Vec<usize>>) -> Vec<usize> {
    let mut dimensions = vec![length];
    if let Some(child) = child {
        dimensions.extend(child);
    }
    dimensions
}

pub(super) fn decode(element_oid: u32, data: &[u8]) -> Result<Value, Error> {
    // Value::Array has no lower-bound metadata. Preserve the existing lossless
    // text representation for arrays whose PostgreSQL subscripts differ from 1.
    if data.first() == Some(&b'[') {
        return decode_value(oid::TEXT, Some(data), Format::Text);
    }
    let mut input = data;
    let (values, _) = read_level(element_oid, &mut input, 1)?;
    if !input.is_empty() {
        return Err(array_error("trailing bytes after array"));
    }
    Ok(Value::Array(values))
}

fn read_level(
    element_oid: u32,
    input: &mut &[u8],
    depth: usize,
) -> Result<(Vec<Value>, Vec<usize>), Error> {
    if depth > MAX_DIMENSIONS {
        return Err(array_error("too many array dimensions"));
    }
    *input = input
        .strip_prefix(b"{")
        .ok_or_else(|| array_error("expected opening brace"))?;
    let mut values = Vec::new();
    let mut child_shape = None;
    if let Some(rest) = input.strip_prefix(b"}") {
        *input = rest;
        return Ok((values, vec![0]));
    }
    loop {
        let (value, shape) = if input.first() == Some(&b'{') {
            let (nested, shape) = read_level(element_oid, input, depth + 1)?;
            (Value::Array(nested), shape)
        } else {
            (read_element(element_oid, input)?, Vec::new())
        };
        record_shape(&mut child_shape, shape)?;
        values.push(value);
        match input.split_first() {
            Some((b'}', rest)) => {
                *input = rest;
                break;
            }
            Some((b',', rest)) => *input = rest,
            _ => return Err(array_error("expected array separator or closing brace")),
        }
    }
    let shape = level_shape(values.len(), child_shape);
    Ok((values, shape))
}

// PostgreSQL quotes every element containing delimiters or escape characters
// on output. Ordinary unquoted numbers and strings can be decoded in place.
fn read_element(element_oid: u32, input: &mut &[u8]) -> Result<Value, Error> {
    if let Some(mut rest) = input.strip_prefix(b"\"") {
        let mut bytes = Vec::new();
        while let Some((&byte, tail)) = rest.split_first() {
            rest = tail;
            match byte {
                b'"' => {
                    *input = rest;
                    return decode_value(element_oid, Some(&bytes), Format::Text);
                }
                b'\\' => {
                    let (&escaped, tail) = rest
                        .split_first()
                        .ok_or_else(|| array_error("unterminated array escape"))?;
                    bytes.push(escaped);
                    rest = tail;
                }
                _ => bytes.push(byte),
            }
        }
        return Err(array_error("unterminated quoted array element"));
    }
    let end = input
        .iter()
        .position(|byte| matches!(byte, b',' | b'}'))
        .ok_or_else(|| array_error("unterminated array"))?;
    let (bytes, rest) = input.split_at(end);
    if bytes.is_empty() || bytes.iter().any(|b| matches!(b, b'"' | b'{' | b'\\')) {
        return Err(array_error("invalid unquoted array element"));
    }
    *input = rest;
    if bytes == b"NULL" {
        return Ok(Value::Null);
    }
    decode_value(element_oid, Some(bytes), Format::Text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_elements_and_nulls_round_trip() {
        let texts = ["", "NULL", "a,b", " {x} ", "🦀", "a\"b\\c"];
        let mut values: Vec<Value> = texts.into_iter().map(Value::from).collect();
        values.push(Value::Null);
        let (bytes, oid) = encode(&values).unwrap();
        assert_eq!(oid, oid::TEXT_ARRAY);
        assert_eq!(decode(oid::TEXT, &bytes).unwrap(), Value::Array(values));
        assert_eq!(
            decode(oid::TEXT, br#"{NULL,"NULL",unquoted}"#).unwrap(),
            Value::Array(vec![
                Value::Null,
                Value::from("NULL"),
                Value::from("unquoted")
            ])
        );
    }

    #[test]
    fn multidimensional_arrays_use_the_scalar_oid() {
        let rows = vec![
            Value::Array(vec![1.into(), Value::Null]),
            vec![2_i32, 3].into(),
        ];
        let (bytes, oid) = encode(&rows).unwrap();
        assert_eq!(oid, oid::INT4_ARRAY);
        assert_eq!(
            decode_value(oid, Some(&bytes), Format::Text).unwrap(),
            Value::Array(rows)
        );
        assert_eq!(encode(&[]).unwrap(), (b"{}".to_vec(), 0));
        assert_eq!(encode(&[Value::Null]).unwrap(), (b"{NULL}".to_vec(), 0));
        assert_eq!(decode(oid::INT4, b"{}").unwrap(), Value::Array(vec![]));
        assert_eq!(
            decode(oid::INT4, b"[0:1]={1,2}").unwrap(),
            Value::from("[0:1]={1,2}")
        );
    }

    #[test]
    fn invalid_arrays_fail_without_emitting_a_binding() {
        for values in [
            vec![Value::Default],
            vec![1.into(), "one".into()],
            vec![vec![1_i32].into(), vec![2_i32, 3].into()],
            vec![Value::Null, vec![1_i32].into()],
        ] {
            assert!(encode(&values).is_err());
        }
        for data in [
            b"{1,}".as_slice(),
            br#"{"unfinished}"#,
            b"{{1},{2,3}}",
            b"{1}extra",
            b"{{{{{{{1}}}}}}}",
        ] {
            assert!(decode(oid::INT4, data).is_err());
        }
    }
}
