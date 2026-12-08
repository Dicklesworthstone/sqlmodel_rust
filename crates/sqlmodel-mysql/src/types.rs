//! MySQL type system and type conversion.
//!
//! This module provides:
//! - MySQL field type constants
//! - Encoding/decoding between Rust types and MySQL wire format
//! - Type information for column definitions
//!
//! # MySQL Type System
//!
//! MySQL uses field type codes in result sets and binary protocol.
//! The encoding differs between text protocol (all strings) and
//! binary protocol (type-specific binary encoding).

#![allow(clippy::cast_possible_truncation)]

use sqlmodel_core::{Row, Value};

use crate::protocol::PacketReader;

/// MySQL field type codes.
///
/// These are the `MYSQL_TYPE_*` constants from the MySQL C API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FieldType {
    /// DECIMAL (MYSQL_TYPE_DECIMAL)
    Decimal = 0x00,
    /// TINYINT (MYSQL_TYPE_TINY)
    Tiny = 0x01,
    /// SMALLINT (MYSQL_TYPE_SHORT)
    Short = 0x02,
    /// INT (MYSQL_TYPE_LONG)
    Long = 0x03,
    /// FLOAT (MYSQL_TYPE_FLOAT)
    Float = 0x04,
    /// DOUBLE (MYSQL_TYPE_DOUBLE)
    Double = 0x05,
    /// NULL (MYSQL_TYPE_NULL)
    Null = 0x06,
    /// TIMESTAMP (MYSQL_TYPE_TIMESTAMP)
    Timestamp = 0x07,
    /// BIGINT (MYSQL_TYPE_LONGLONG)
    LongLong = 0x08,
    /// MEDIUMINT (MYSQL_TYPE_INT24)
    Int24 = 0x09,
    /// DATE (MYSQL_TYPE_DATE)
    Date = 0x0A,
    /// TIME (MYSQL_TYPE_TIME)
    Time = 0x0B,
    /// DATETIME (MYSQL_TYPE_DATETIME)
    DateTime = 0x0C,
    /// YEAR (MYSQL_TYPE_YEAR)
    Year = 0x0D,
    /// NEWDATE (MYSQL_TYPE_NEWDATE) - internal use
    NewDate = 0x0E,
    /// VARCHAR (MYSQL_TYPE_VARCHAR)
    VarChar = 0x0F,
    /// BIT (MYSQL_TYPE_BIT)
    Bit = 0x10,
    /// TIMESTAMP2 (MYSQL_TYPE_TIMESTAMP2) - MySQL 5.6+
    Timestamp2 = 0x11,
    /// DATETIME2 (MYSQL_TYPE_DATETIME2) - MySQL 5.6+
    DateTime2 = 0x12,
    /// TIME2 (MYSQL_TYPE_TIME2) - MySQL 5.6+
    Time2 = 0x13,
    /// JSON (MYSQL_TYPE_JSON) - MySQL 5.7.8+
    Json = 0xF5,
    /// NEWDECIMAL (MYSQL_TYPE_NEWDECIMAL)
    NewDecimal = 0xF6,
    /// ENUM (MYSQL_TYPE_ENUM)
    Enum = 0xF7,
    /// SET (MYSQL_TYPE_SET)
    Set = 0xF8,
    /// TINYBLOB (MYSQL_TYPE_TINY_BLOB)
    TinyBlob = 0xF9,
    /// MEDIUMBLOB (MYSQL_TYPE_MEDIUM_BLOB)
    MediumBlob = 0xFA,
    /// LONGBLOB (MYSQL_TYPE_LONG_BLOB)
    LongBlob = 0xFB,
    /// BLOB (MYSQL_TYPE_BLOB)
    Blob = 0xFC,
    /// VARCHAR (MYSQL_TYPE_VAR_STRING)
    VarString = 0xFD,
    /// CHAR (MYSQL_TYPE_STRING)
    String = 0xFE,
    /// GEOMETRY (MYSQL_TYPE_GEOMETRY)
    Geometry = 0xFF,
}

impl FieldType {
    /// Parse a field type from a byte.
    #[must_use]
    pub fn from_u8(value: u8) -> Self {
        match value {
            0x00 => FieldType::Decimal,
            0x01 => FieldType::Tiny,
            0x02 => FieldType::Short,
            0x03 => FieldType::Long,
            0x04 => FieldType::Float,
            0x05 => FieldType::Double,
            0x06 => FieldType::Null,
            0x07 => FieldType::Timestamp,
            0x08 => FieldType::LongLong,
            0x09 => FieldType::Int24,
            0x0A => FieldType::Date,
            0x0B => FieldType::Time,
            0x0C => FieldType::DateTime,
            0x0D => FieldType::Year,
            0x0E => FieldType::NewDate,
            0x0F => FieldType::VarChar,
            0x10 => FieldType::Bit,
            0x11 => FieldType::Timestamp2,
            0x12 => FieldType::DateTime2,
            0x13 => FieldType::Time2,
            0xF5 => FieldType::Json,
            0xF6 => FieldType::NewDecimal,
            0xF7 => FieldType::Enum,
            0xF8 => FieldType::Set,
            0xF9 => FieldType::TinyBlob,
            0xFA => FieldType::MediumBlob,
            0xFB => FieldType::LongBlob,
            0xFC => FieldType::Blob,
            0xFD => FieldType::VarString,
            0xFE => FieldType::String,
            0xFF => FieldType::Geometry,
            _ => FieldType::String, // Unknown types treated as string
        }
    }

    /// Check if this is an integer type.
    #[must_use]
    pub const fn is_integer(self) -> bool {
        matches!(
            self,
            FieldType::Tiny
                | FieldType::Short
                | FieldType::Long
                | FieldType::LongLong
                | FieldType::Int24
                | FieldType::Year
        )
    }

    /// Check if this is a floating-point type.
    #[must_use]
    pub const fn is_float(self) -> bool {
        matches!(self, FieldType::Float | FieldType::Double)
    }

    /// Check if this is a decimal type.
    #[must_use]
    pub const fn is_decimal(self) -> bool {
        matches!(self, FieldType::Decimal | FieldType::NewDecimal)
    }

    /// Check if this is a string type.
    #[must_use]
    pub const fn is_string(self) -> bool {
        matches!(
            self,
            FieldType::VarChar
                | FieldType::VarString
                | FieldType::String
                | FieldType::Enum
                | FieldType::Set
        )
    }

    /// Check if this is a binary/blob type.
    #[must_use]
    pub const fn is_blob(self) -> bool {
        matches!(
            self,
            FieldType::TinyBlob
                | FieldType::MediumBlob
                | FieldType::LongBlob
                | FieldType::Blob
                | FieldType::Geometry
        )
    }

    /// Check if this is a date/time type.
    #[must_use]
    pub const fn is_temporal(self) -> bool {
        matches!(
            self,
            FieldType::Date
                | FieldType::Time
                | FieldType::DateTime
                | FieldType::Timestamp
                | FieldType::NewDate
                | FieldType::Timestamp2
                | FieldType::DateTime2
                | FieldType::Time2
        )
    }

    /// Get the type name as a string.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            FieldType::Decimal => "DECIMAL",
            FieldType::Tiny => "TINYINT",
            FieldType::Short => "SMALLINT",
            FieldType::Long => "INT",
            FieldType::Float => "FLOAT",
            FieldType::Double => "DOUBLE",
            FieldType::Null => "NULL",
            FieldType::Timestamp => "TIMESTAMP",
            FieldType::LongLong => "BIGINT",
            FieldType::Int24 => "MEDIUMINT",
            FieldType::Date => "DATE",
            FieldType::Time => "TIME",
            FieldType::DateTime => "DATETIME",
            FieldType::Year => "YEAR",
            FieldType::NewDate => "DATE",
            FieldType::VarChar => "VARCHAR",
            FieldType::Bit => "BIT",
            FieldType::Timestamp2 => "TIMESTAMP",
            FieldType::DateTime2 => "DATETIME",
            FieldType::Time2 => "TIME",
            FieldType::Json => "JSON",
            FieldType::NewDecimal => "DECIMAL",
            FieldType::Enum => "ENUM",
            FieldType::Set => "SET",
            FieldType::TinyBlob => "TINYBLOB",
            FieldType::MediumBlob => "MEDIUMBLOB",
            FieldType::LongBlob => "LONGBLOB",
            FieldType::Blob => "BLOB",
            FieldType::VarString => "VARCHAR",
            FieldType::String => "CHAR",
            FieldType::Geometry => "GEOMETRY",
        }
    }
}

/// Column flags in result set metadata.
#[allow(dead_code)]
pub mod column_flags {
    pub const NOT_NULL: u16 = 1;
    pub const PRIMARY_KEY: u16 = 2;
    pub const UNIQUE_KEY: u16 = 4;
    pub const MULTIPLE_KEY: u16 = 8;
    pub const BLOB: u16 = 16;
    pub const UNSIGNED: u16 = 32;
    pub const ZEROFILL: u16 = 64;
    pub const BINARY: u16 = 128;
    pub const ENUM: u16 = 256;
    pub const AUTO_INCREMENT: u16 = 512;
    pub const TIMESTAMP: u16 = 1024;
    pub const SET: u16 = 2048;
    pub const NO_DEFAULT_VALUE: u16 = 4096;
    pub const ON_UPDATE_NOW: u16 = 8192;
    pub const NUM: u16 = 32768;
}

/// Column definition from a result set.
#[derive(Debug, Clone)]
pub struct ColumnDef {
    /// Catalog name (always "def")
    pub catalog: String,
    /// Schema (database) name
    pub schema: String,
    /// Table name (or alias)
    pub table: String,
    /// Original table name
    pub org_table: String,
    /// Column name (or alias)
    pub name: String,
    /// Original column name
    pub org_name: String,
    /// Character set number
    pub charset: u16,
    /// Column length
    pub column_length: u32,
    /// Column type
    pub column_type: FieldType,
    /// Column flags
    pub flags: u16,
    /// Number of decimals
    pub decimals: u8,
}

impl ColumnDef {
    /// Check if the column is NOT NULL.
    #[must_use]
    pub const fn is_not_null(&self) -> bool {
        self.flags & column_flags::NOT_NULL != 0
    }

    /// Check if the column is a primary key.
    #[must_use]
    pub const fn is_primary_key(&self) -> bool {
        self.flags & column_flags::PRIMARY_KEY != 0
    }

    /// Check if the column is unsigned.
    #[must_use]
    pub const fn is_unsigned(&self) -> bool {
        self.flags & column_flags::UNSIGNED != 0
    }

    /// Check if the column is auto-increment.
    #[must_use]
    pub const fn is_auto_increment(&self) -> bool {
        self.flags & column_flags::AUTO_INCREMENT != 0
    }

    /// Check if the column is binary.
    #[must_use]
    pub const fn is_binary(&self) -> bool {
        self.flags & column_flags::BINARY != 0
    }

    /// Check if the column is a BLOB type.
    #[must_use]
    pub const fn is_blob(&self) -> bool {
        self.flags & column_flags::BLOB != 0
    }
}

/// Character set number MySQL uses for binary strings (`BINARY`, `VARBINARY`,
/// `*BLOB`).
pub const BINARY_CHARSET: u16 = 63;

/// Number of rows to retain while consuming a complete result set.
#[derive(Clone, Copy)]
pub(crate) enum ResultRows {
    All,
    First,
}

impl ResultRows {
    pub(crate) fn read_text(
        self,
        rows: &mut Vec<Row>,
        data: &[u8],
        columns: &[ColumnDef],
    ) -> Result<(), &'static str> {
        if matches!(self, Self::First) && !rows.is_empty() {
            // Validate each discarded field, including its length and the end
            // of the packet, without allocating Values or copying payloads.
            return PacketReader::new(data).read_text_row(columns.len(), |_, _| {});
        }
        rows.push(decode_text_row(data, columns)?);
        Ok(())
    }

    pub(crate) fn read_binary(
        self,
        rows: &mut Vec<Row>,
        data: &[u8],
        columns: &[ColumnDef],
    ) -> Result<(), &'static str> {
        if matches!(self, Self::First) && !rows.is_empty() {
            return PacketReader::new(data)
                .read_binary_row(columns.iter().map(|col| col.column_type), |_, _| {});
        }
        rows.push(decode_binary_row(data, columns)?);
        Ok(())
    }
}

/// Decode only complete text rows. A wire error must not fabricate SQL NULLs
/// that could subsequently overwrite tracked model fields during refresh.
pub(crate) fn decode_text_row(data: &[u8], columns: &[ColumnDef]) -> Result<Row, &'static str> {
    let mut values = Vec::with_capacity(columns.len());
    PacketReader::new(data).read_text_row(columns.len(), |index, data| {
        let column = &columns[index];
        values.push(data.map_or(Value::Null, |data| {
            decode_text_value(
                column.column_type,
                data,
                column.is_unsigned(),
                column.charset,
            )
        }));
    })?;
    Ok(Row::new(
        columns.iter().map(|column| column.name.clone()).collect(),
        values,
    ))
}

/// Validate binary framing before each value conversion. In particular,
/// length prefixes cannot overflow or consume bytes belonging to another row.
pub(crate) fn decode_binary_row(data: &[u8], columns: &[ColumnDef]) -> Result<Row, &'static str> {
    let mut values = Vec::with_capacity(columns.len());
    PacketReader::new(data).read_binary_row(
        columns.iter().map(|column| column.column_type),
        |index, data| {
            let column = &columns[index];
            values.push(data.map_or(Value::Null, |data| {
                decode_binary_value_with_len(
                    data,
                    column.column_type,
                    column.is_unsigned(),
                    column.charset,
                )
                .0
            }));
        },
    )?;
    Ok(Row::new(
        columns.iter().map(|column| column.name.clone()).collect(),
        values,
    ))
}

/// TEXT and BLOB travel on the same wire types (`MYSQL_TYPE_BLOB` and friends),
/// as do CHAR/VARCHAR and BINARY/VARBINARY; only the column's character set
/// tells them apart. Decoding by wire type alone turned every TEXT column into
/// `Value::Bytes` (found by the MySQL integration suite: `name TEXT` read back
/// as BLOB, and `information_schema.CHECK_CONSTRAINTS.CHECK_CLAUSE` was dropped).
fn text_or_bytes(data: &[u8], charset: u16) -> Value {
    if charset == BINARY_CHARSET {
        Value::Bytes(data.to_vec())
    } else {
        Value::Text(String::from_utf8_lossy(data).into_owned())
    }
}

/// Decode a text protocol value to a sqlmodel Value.
///
/// In text protocol, all values are transmitted as strings.
/// This function parses the string based on the column type; `charset` is the
/// column's character set number and decides text versus bytes for string and
/// blob wire types.
/// An unsigned 64-bit column value as a `Value`: `BigInt` while it fits,
/// otherwise the exact digits as `Decimal` (there is no unsigned variant, and
/// wrapping it into a negative number, as both decoders did until 2026-09,
/// silently corrupted every value above `i64::MAX`).
fn unsigned_bigint(v: u64) -> Value {
    i64::try_from(v).map_or_else(|_| Value::Decimal(v.to_string()), Value::BigInt)
}

pub fn decode_text_value(
    field_type: FieldType,
    data: &[u8],
    is_unsigned: bool,
    charset: u16,
) -> Value {
    let text = String::from_utf8_lossy(data);

    match field_type {
        // TINYINT (8-bit)
        FieldType::Tiny => {
            if is_unsigned {
                // Widened: 200 in a TINYINT UNSIGNED is not -56.
                text.parse::<u8>().map_or_else(
                    |_| Value::Text(text.into_owned()),
                    |v| Value::SmallInt(i16::from(v)),
                )
            } else {
                text.parse::<i8>()
                    .map_or_else(|_| Value::Text(text.into_owned()), Value::TinyInt)
            }
        }
        // SMALLINT (16-bit)
        FieldType::Short | FieldType::Year => {
            if is_unsigned {
                text.parse::<u16>().map_or_else(
                    |_| Value::Text(text.into_owned()),
                    |v| Value::Int(i32::from(v)),
                )
            } else {
                text.parse::<i16>()
                    .map_or_else(|_| Value::Text(text.into_owned()), Value::SmallInt)
            }
        }
        // INT/MEDIUMINT (32-bit)
        FieldType::Long | FieldType::Int24 => {
            if is_unsigned {
                text.parse::<u32>().map_or_else(
                    |_| Value::Text(text.into_owned()),
                    |v| Value::BigInt(i64::from(v)),
                )
            } else {
                text.parse::<i32>()
                    .map_or_else(|_| Value::Text(text.into_owned()), Value::Int)
            }
        }
        // BIGINT (64-bit)
        FieldType::LongLong => {
            if is_unsigned {
                text.parse::<u64>()
                    .map_or_else(|_| Value::Text(text.into_owned()), unsigned_bigint)
            } else {
                text.parse::<i64>()
                    .map_or_else(|_| Value::Text(text.into_owned()), Value::BigInt)
            }
        }

        // FLOAT (32-bit)
        FieldType::Float => text
            .parse::<f32>()
            .map_or_else(|_| Value::Text(text.into_owned()), Value::Float),

        // DOUBLE (64-bit)
        FieldType::Double => text
            .parse::<f64>()
            .map_or_else(|_| Value::Text(text.into_owned()), Value::Double),

        // Decimal (keep as text to preserve precision)
        FieldType::Decimal | FieldType::NewDecimal => Value::Text(text.into_owned()),

        // TEXT/BLOB and CHAR/VARCHAR/BINARY/VARBINARY: the charset decides.
        FieldType::TinyBlob
        | FieldType::MediumBlob
        | FieldType::LongBlob
        | FieldType::Blob
        | FieldType::VarChar
        | FieldType::VarString
        | FieldType::String
        | FieldType::Enum
        | FieldType::Set => text_or_bytes(data, charset),
        FieldType::Geometry | FieldType::Bit => Value::Bytes(data.to_vec()),

        // JSON
        FieldType::Json => {
            // Try to parse as JSON, fall back to text
            serde_json::from_str(&text).map_or_else(|_| Value::Text(text.into_owned()), Value::Json)
        }

        // NULL type
        FieldType::Null => Value::Null,

        // Temporal types (text protocol transmits them as strings).
        FieldType::Date | FieldType::NewDate => decode_text_date(text.as_ref()),
        FieldType::Time | FieldType::Time2 => decode_text_time(text.as_ref()),
        FieldType::DateTime
        | FieldType::Timestamp
        | FieldType::DateTime2
        | FieldType::Timestamp2 => decode_text_datetime_or_timestamp(text.as_ref()),
    }
}

fn decode_text_date(original: &str) -> Value {
    let trimmed = original.trim();
    if trimmed.is_empty() {
        return Value::Text(original.to_string());
    }
    // MySQL "zero date" sentinel.
    if trimmed == "0000-00-00" {
        return Value::Text("0000-00-00".to_string());
    }

    let bytes = trimmed.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return Value::Text(original.to_string());
    }

    let year_i32 = parse_4_digits(bytes, 0).and_then(|v| i32::try_from(v).ok());
    let month_u32 = parse_2_digits(bytes, 5);
    let day_u32 = parse_2_digits(bytes, 8);

    match (year_i32, month_u32, day_u32) {
        (Some(year), Some(month), Some(day)) => ymd_to_days_since_unix_epoch(year, month, day)
            .map_or_else(|| Value::Text(original.to_string()), Value::Date),
        _ => Value::Text(original.to_string()),
    }
}

fn decode_text_time(original: &str) -> Value {
    let trimmed = original.trim();
    if trimmed.is_empty() {
        return Value::Text(original.to_string());
    }
    // Preserve the common "zero time" sentinel as text (parity with binary len=0 behavior).
    if trimmed == "00:00:00" || trimmed == "-00:00:00" {
        return Value::Text(trimmed.to_string());
    }

    let mut bytes = trimmed.as_bytes();
    let mut negative = false;
    if let Some((&first, rest)) = bytes.split_first()
        && first == b'-'
    {
        negative = true;
        bytes = rest;
    }

    // Support both "HH:MM:SS[.ffffff]" and "D HH:MM:SS[.ffffff]".
    let (days_part, time_part) = match bytes.iter().position(|&c| c == b' ') {
        Some(sp) => (&bytes[..sp], &bytes[sp + 1..]),
        None => (&[][..], bytes),
    };

    let days: i64 = if days_part.is_empty() {
        0
    } else {
        let Ok(ds) = std::str::from_utf8(days_part) else {
            return Value::Text(original.to_string());
        };
        let Ok(d) = ds.parse::<i64>() else {
            return Value::Text(original.to_string());
        };
        d
    };

    // Split off fractional seconds.
    let (hms, frac) = match time_part.iter().position(|&c| c == b'.') {
        Some(dot) => (&time_part[..dot], Some(&time_part[dot + 1..])),
        None => (time_part, None),
    };

    let mut it = hms.split(|&c| c == b':');
    let Some(hh) = it.next() else {
        return Value::Text(original.to_string());
    };
    let Some(mm) = it.next() else {
        return Value::Text(original.to_string());
    };
    let Some(ss) = it.next() else {
        return Value::Text(original.to_string());
    };
    if it.next().is_some() {
        return Value::Text(original.to_string());
    }

    let Ok(hh_s) = std::str::from_utf8(hh) else {
        return Value::Text(original.to_string());
    };
    let Ok(mm_s) = std::str::from_utf8(mm) else {
        return Value::Text(original.to_string());
    };
    let Ok(ss_s) = std::str::from_utf8(ss) else {
        return Value::Text(original.to_string());
    };

    let Ok(hours) = hh_s.parse::<i64>() else {
        return Value::Text(original.to_string());
    };
    let Ok(minutes) = mm_s.parse::<i64>() else {
        return Value::Text(original.to_string());
    };
    let Ok(seconds) = ss_s.parse::<i64>() else {
        return Value::Text(original.to_string());
    };

    if !(0..=59).contains(&minutes) || !(0..=59).contains(&seconds) {
        return Value::Text(original.to_string());
    }

    let micros: i64 = match frac {
        None => 0,
        Some(fr) => {
            // MySQL emits up to 6 digits. Pad right with zeros.
            let mut us: i64 = 0;
            let mut n = 0usize;
            for &c in fr {
                if n == 6 {
                    break;
                }
                if !c.is_ascii_digit() {
                    return Value::Text(original.to_string());
                }
                us = us.saturating_mul(10).saturating_add(i64::from(c - b'0'));
                n += 1;
            }
            for _ in n..6 {
                us = us.saturating_mul(10);
            }
            us
        }
    };

    let total_seconds = days
        .saturating_mul(24)
        .saturating_add(hours)
        .saturating_mul(3600)
        .saturating_add(minutes.saturating_mul(60))
        .saturating_add(seconds);
    let total_micros = total_seconds
        .saturating_mul(1_000_000)
        .saturating_add(micros);

    let signed = if negative {
        -total_micros
    } else {
        total_micros
    };
    Value::Time(signed)
}

fn decode_text_datetime_or_timestamp(original: &str) -> Value {
    let trimmed = original.trim();
    if trimmed.is_empty() {
        return Value::Text(original.to_string());
    }
    // MySQL "zero datetime" sentinel.
    if trimmed.starts_with("0000-00-00") {
        return Value::Text(trimmed.to_string());
    }

    // Accept "YYYY-MM-DD", "YYYY-MM-DD HH:MM:SS", "YYYY-MM-DDTHH:MM:SS" with optional ".ffffff".
    let (date_part, rest) = if trimmed.len() >= 10 {
        (&trimmed[..10], &trimmed[10..])
    } else {
        return Value::Text(original.to_string());
    };
    let date_b = date_part.as_bytes();
    if date_b.len() != 10 || date_b[4] != b'-' || date_b[7] != b'-' {
        return Value::Text(original.to_string());
    }

    let year = parse_4_digits(date_b, 0).and_then(|v| i32::try_from(v).ok());
    let month = parse_2_digits(date_b, 5);
    let day = parse_2_digits(date_b, 8);
    let (Some(year), Some(month), Some(day)) = (year, month, day) else {
        return Value::Text(original.to_string());
    };

    let Some(days) = ymd_to_days_since_unix_epoch(year, month, day) else {
        return Value::Text(original.to_string());
    };

    // Default midnight if no time part.
    let mut hour: u32 = 0;
    let mut minute: u32 = 0;
    let mut second: u32 = 0;
    let mut micros: u32 = 0;

    let rest = rest.trim_start();
    if !rest.is_empty() {
        let rest = rest.strip_prefix('T').unwrap_or(rest);
        let rest = rest.trim_start();

        // Split off fractional seconds.
        let (hms_part, frac) = match rest.find('.') {
            Some(dot) => (&rest[..dot], Some(&rest[dot + 1..])),
            None => (rest, None),
        };

        if hms_part.len() < 8 {
            return Value::Text(original.to_string());
        }
        let hms_b = hms_part.as_bytes();
        if hms_b.len() != 8 || hms_b[2] != b':' || hms_b[5] != b':' {
            return Value::Text(original.to_string());
        }
        let Some(hh) = parse_2_digits(hms_b, 0) else {
            return Value::Text(original.to_string());
        };
        let Some(mm) = parse_2_digits(hms_b, 3) else {
            return Value::Text(original.to_string());
        };
        let Some(ss) = parse_2_digits(hms_b, 6) else {
            return Value::Text(original.to_string());
        };
        if hh > 23 || mm > 59 || ss > 59 {
            return Value::Text(original.to_string());
        }
        hour = hh;
        minute = mm;
        second = ss;

        if let Some(frac) = frac {
            let frac = frac.trim();
            let fb = frac.as_bytes();
            let mut us: u32 = 0;
            let mut n = 0usize;
            for &c in fb {
                if n == 6 {
                    break;
                }
                if !c.is_ascii_digit() {
                    return Value::Text(original.to_string());
                }
                us = us.saturating_mul(10).saturating_add(u32::from(c - b'0'));
                n += 1;
            }
            for _ in n..6 {
                us = us.saturating_mul(10);
            }
            micros = us;
        }
    }

    let day_us = i128::from(days) * 86_400_i128 * 1_000_000_i128;
    let tod_us =
        (i128::from(hour) * 3_600_i128 + i128::from(minute) * 60_i128 + i128::from(second))
            * 1_000_000_i128
            + i128::from(micros);
    let total = day_us + tod_us;
    let Ok(total_i64) = i64::try_from(total) else {
        return Value::Text(original.to_string());
    };

    Value::Timestamp(total_i64)
}

fn parse_2_digits(bytes: &[u8], offset: usize) -> Option<u32> {
    if bytes.len() < offset + 2 {
        return None;
    }
    let d0 = bytes[offset];
    let d1 = bytes[offset + 1];
    if !d0.is_ascii_digit() || !d1.is_ascii_digit() {
        return None;
    }
    Some(u32::from(d0 - b'0') * 10 + u32::from(d1 - b'0'))
}

fn parse_4_digits(bytes: &[u8], offset: usize) -> Option<u32> {
    if bytes.len() < offset + 4 {
        return None;
    }
    let mut v: u32 = 0;
    for i in 0..4 {
        let d = bytes[offset + i];
        if !d.is_ascii_digit() {
            return None;
        }
        v = v * 10 + u32::from(d - b'0');
    }
    Some(v)
}

/// Decode a binary protocol value to a sqlmodel Value.
///
/// In binary protocol, values are encoded in type-specific binary formats.
pub fn decode_binary_value(
    field_type: FieldType,
    data: &[u8],
    is_unsigned: bool,
    charset: u16,
) -> Value {
    match field_type {
        // TINY (1 byte)
        FieldType::Tiny => {
            if data.is_empty() {
                return Value::Null;
            }
            // Both signed and unsigned map to i8 (interpretation differs at application level)
            let _ = is_unsigned;
            Value::TinyInt(data[0] as i8)
        }

        // SHORT (2 bytes, little-endian)
        FieldType::Short | FieldType::Year => {
            if data.len() < 2 {
                return Value::Null;
            }
            let val = u16::from_le_bytes([data[0], data[1]]);
            // Both signed and unsigned map to i16 (interpretation differs at application level)
            let _ = is_unsigned;
            Value::SmallInt(val as i16)
        }

        // LONG/INT24 (4 bytes, little-endian)
        FieldType::Long | FieldType::Int24 => {
            if data.len() < 4 {
                return Value::Null;
            }
            let val = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
            // Both signed and unsigned map to i32 (interpretation differs at application level)
            let _ = is_unsigned;
            Value::Int(val as i32)
        }

        // LONGLONG (8 bytes, little-endian)
        FieldType::LongLong => {
            if data.len() < 8 {
                return Value::Null;
            }
            let val = u64::from_le_bytes([
                data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
            ]);
            // Both signed and unsigned map to i64 (interpretation differs at application level)
            let _ = is_unsigned;
            Value::BigInt(val as i64)
        }

        // FLOAT (4 bytes)
        FieldType::Float => {
            if data.len() < 4 {
                return Value::Null;
            }
            let val = f32::from_le_bytes([data[0], data[1], data[2], data[3]]);
            Value::Float(val)
        }

        // DOUBLE (8 bytes)
        FieldType::Double => {
            if data.len() < 8 {
                return Value::Null;
            }
            let val = f64::from_le_bytes([
                data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
            ]);
            Value::Double(val)
        }

        // TEXT/BLOB and CHAR/VARCHAR/BINARY/VARBINARY: the charset decides.
        FieldType::TinyBlob
        | FieldType::MediumBlob
        | FieldType::LongBlob
        | FieldType::Blob
        | FieldType::VarChar
        | FieldType::VarString
        | FieldType::String
        | FieldType::Enum
        | FieldType::Set => text_or_bytes(data, charset),
        FieldType::Geometry | FieldType::Bit => Value::Bytes(data.to_vec()),

        // JSON
        FieldType::Json => {
            let text = String::from_utf8_lossy(data);
            serde_json::from_str(&text).map_or_else(|_| Value::Bytes(data.to_vec()), Value::Json)
        }

        // Date/Time types - binary format encodes components
        FieldType::Date
        | FieldType::NewDate
        | FieldType::Time
        | FieldType::DateTime
        | FieldType::Timestamp
        | FieldType::Time2
        | FieldType::DateTime2
        | FieldType::Timestamp2 => decode_binary_temporal_value(field_type, data),

        // Decimal types - keep as text for precision
        FieldType::Decimal | FieldType::NewDecimal => {
            Value::Text(String::from_utf8_lossy(data).into_owned())
        }

        FieldType::Null => Value::Null,
    }
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Convert (year, month, day) to days since Unix epoch (1970-01-01), if valid.
///
/// Inverse of `days_to_ymd()` in `protocol/prepared.rs` (Howard Hinnant algorithm).
fn ymd_to_days_since_unix_epoch(year: i32, month: u32, day: u32) -> Option<i32> {
    if year <= 0 || !(1..=12).contains(&month) {
        return None;
    }
    let dim = days_in_month(year, month);
    if day == 0 || day > dim {
        return None;
    }

    let mut y = i64::from(year);
    let m = i64::from(month);
    let d = i64::from(day);

    // Shift Jan/Feb to previous year.
    y -= if m <= 2 { 1 } else { 0 };

    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400; // [0, 399]
    let mp = m + if m > 2 { -3 } else { 9 }; // March=0..Feb=11
    let doy = (153 * mp + 2) / 5 + d - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    let z = era * 146_097 + doe - 719_468; // 1970-01-01 -> 0

    i32::try_from(z).ok()
}

fn decode_binary_temporal_value(field_type: FieldType, data: &[u8]) -> Value {
    match field_type {
        FieldType::Date | FieldType::NewDate => {
            if data.len() < 4 {
                return Value::Text("0000-00-00".to_string());
            }
            let year = i32::from(u16::from_le_bytes([data[0], data[1]]));
            let month = u32::from(data[2]);
            let day = u32::from(data[3]);

            match ymd_to_days_since_unix_epoch(year, month, day) {
                Some(days) => Value::Date(days),
                None => Value::Text(format!("{year:04}-{month:02}-{day:02}")),
            }
        }

        FieldType::Time | FieldType::Time2 => {
            if data.len() < 8 {
                return Value::Text("00:00:00".to_string());
            }
            let is_negative = data[0] != 0;
            let days = i64::from(u32::from_le_bytes([data[1], data[2], data[3], data[4]]));
            let hours = i64::from(data[5]);
            let minutes = i64::from(data[6]);
            let seconds = i64::from(data[7]);
            let micros = if data.len() >= 12 {
                i64::from(u32::from_le_bytes([data[8], data[9], data[10], data[11]]))
            } else {
                0
            };

            let total_seconds = days
                .saturating_mul(24)
                .saturating_add(hours) // hours is 0..23 in MySQL binary format
                .saturating_mul(3600)
                .saturating_add(minutes.saturating_mul(60))
                .saturating_add(seconds);
            let total_micros = total_seconds
                .saturating_mul(1_000_000)
                .saturating_add(micros);

            let signed = if is_negative {
                -total_micros
            } else {
                total_micros
            };
            Value::Time(signed)
        }

        FieldType::DateTime
        | FieldType::Timestamp
        | FieldType::DateTime2
        | FieldType::Timestamp2 => {
            if data.len() < 4 {
                return Value::Text("0000-00-00 00:00:00".to_string());
            }

            let year = i32::from(u16::from_le_bytes([data[0], data[1]]));
            let month = u32::from(data[2]);
            let day = u32::from(data[3]);

            let (hour, minute, second, micros) = if data.len() >= 7 {
                let hour = u32::from(data[4]);
                let minute = u32::from(data[5]);
                let second = u32::from(data[6]);
                let micros = if data.len() >= 11 {
                    u32::from_le_bytes([data[7], data[8], data[9], data[10]])
                } else {
                    0
                };
                (hour, minute, second, micros)
            } else {
                (0, 0, 0, 0)
            };

            let Some(days) = ymd_to_days_since_unix_epoch(year, month, day) else {
                // Preserve zero/invalid date semantics without inventing a bogus epoch value.
                return Value::Text(format!(
                    "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
                ));
            };

            let day_us = i128::from(days) * 86_400_i128 * 1_000_000_i128;
            let tod_us =
                (i128::from(hour) * 3_600_i128 + i128::from(minute) * 60_i128 + i128::from(second))
                    * 1_000_000_i128
                    + i128::from(micros);
            let total = day_us + tod_us;
            let Ok(total_i64) = i64::try_from(total) else {
                return Value::Text(format!(
                    "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
                ));
            };

            Value::Timestamp(total_i64)
        }

        _ => Value::Text(String::from_utf8_lossy(data).into_owned()),
    }
}

/// Encode a sqlmodel Value for binary protocol.
///
/// Returns the encoded bytes for the value.
pub fn encode_binary_value(value: &Value, field_type: FieldType) -> Vec<u8> {
    match value {
        Value::Null => vec![],

        Value::Bool(b) => vec![u8::from(*b)],

        Value::TinyInt(i) => vec![*i as u8],

        Value::SmallInt(i) => i.to_le_bytes().to_vec(),

        Value::Int(i) => i.to_le_bytes().to_vec(),

        Value::BigInt(i) => match field_type {
            FieldType::Tiny => vec![*i as u8],
            FieldType::Short | FieldType::Year => (*i as i16).to_le_bytes().to_vec(),
            FieldType::Long | FieldType::Int24 => (*i as i32).to_le_bytes().to_vec(),
            _ => i.to_le_bytes().to_vec(),
        },

        Value::Float(f) => f.to_le_bytes().to_vec(),

        Value::Double(f) => f.to_le_bytes().to_vec(),

        Value::Decimal(s) => encode_length_prefixed_bytes(s.as_bytes()),

        Value::Text(s) => {
            let bytes = s.as_bytes();
            encode_length_prefixed_bytes(bytes)
        }

        Value::Bytes(b) => encode_length_prefixed_bytes(b),

        Value::Json(j) => {
            let s = j.to_string();
            encode_length_prefixed_bytes(s.as_bytes())
        }

        // Date is days since epoch (i32)
        Value::Date(d) => d.to_le_bytes().to_vec(),

        // Time is microseconds since midnight (i64)
        Value::Time(t) => t.to_le_bytes().to_vec(),

        // Timestamp is microseconds since epoch (i64)
        Value::Timestamp(t) | Value::TimestampTz(t) => t.to_le_bytes().to_vec(),

        // UUID is 16 bytes
        Value::Uuid(u) => encode_length_prefixed_bytes(u),

        // Array - encode as JSON for MySQL
        Value::Array(arr) => {
            let json = sqlmodel_core::value::array_json_text(arr);
            encode_length_prefixed_bytes(json.as_bytes())
        }

        // Default should never reach encode - query builder puts "DEFAULT"
        // directly in SQL text. Return empty bytes as defensive fallback.
        Value::Default => vec![],
    }
}

/// Decode a binary protocol value and return bytes consumed.
///
/// This is used when parsing binary result set rows where we need to know
/// how many bytes each value occupies.
///
/// # Returns
///
/// Tuple of (decoded value, bytes consumed)
pub fn decode_binary_value_with_len(
    data: &[u8],
    field_type: FieldType,
    is_unsigned: bool,
    charset: u16,
) -> (Value, usize) {
    match field_type {
        // Fixed-size integer types. Unsigned columns are widened into the next
        // signed variant; until 2026-09 the flag was ignored and every value
        // above the signed range came back negative.
        FieldType::Tiny => {
            if data.is_empty() {
                return (Value::Null, 0);
            }
            let value = if is_unsigned {
                Value::SmallInt(i16::from(data[0]))
            } else {
                Value::TinyInt(data[0] as i8)
            };
            (value, 1)
        }

        FieldType::Short | FieldType::Year => {
            if data.len() < 2 {
                return (Value::Null, 0);
            }
            let val = u16::from_le_bytes([data[0], data[1]]);
            let value = if is_unsigned {
                Value::Int(i32::from(val))
            } else {
                Value::SmallInt(val as i16)
            };
            (value, 2)
        }

        FieldType::Long | FieldType::Int24 => {
            if data.len() < 4 {
                return (Value::Null, 0);
            }
            let val = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
            let value = if is_unsigned {
                Value::BigInt(i64::from(val))
            } else {
                Value::Int(val as i32)
            };
            (value, 4)
        }

        FieldType::LongLong => {
            if data.len() < 8 {
                return (Value::Null, 0);
            }
            let val = u64::from_le_bytes([
                data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
            ]);
            let value = if is_unsigned {
                unsigned_bigint(val)
            } else {
                Value::BigInt(val as i64)
            };
            (value, 8)
        }

        FieldType::Float => {
            if data.len() < 4 {
                return (Value::Null, 0);
            }
            let val = f32::from_le_bytes([data[0], data[1], data[2], data[3]]);
            (Value::Float(val), 4)
        }

        FieldType::Double => {
            if data.len() < 8 {
                return (Value::Null, 0);
            }
            let val = f64::from_le_bytes([
                data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
            ]);
            (Value::Double(val), 8)
        }

        // Date types - variable length with length prefix byte
        FieldType::Date | FieldType::NewDate => {
            if data.is_empty() {
                return (Value::Null, 0);
            }
            let len = data[0] as usize;
            if len == 0 {
                return (Value::Text("0000-00-00".to_string()), 1);
            }
            if data.len() < 1 + len || len < 4 {
                return (Value::Null, 1);
            }
            let value = decode_binary_temporal_value(field_type, &data[1..=len]);
            (value, 1 + len)
        }

        FieldType::Time | FieldType::Time2 => {
            if data.is_empty() {
                return (Value::Null, 0);
            }
            let len = data[0] as usize;
            if len == 0 {
                return (Value::Text("00:00:00".to_string()), 1);
            }
            if data.len() < 1 + len || len < 8 {
                return (Value::Text("00:00:00".to_string()), 1);
            }
            let value = decode_binary_temporal_value(field_type, &data[1..=len]);
            (value, 1 + len)
        }

        FieldType::DateTime
        | FieldType::Timestamp
        | FieldType::DateTime2
        | FieldType::Timestamp2 => {
            if data.is_empty() {
                return (Value::Null, 0);
            }
            let len = data[0] as usize;
            if len == 0 {
                return (Value::Text("0000-00-00 00:00:00".to_string()), 1);
            }
            if data.len() < 1 + len {
                return (Value::Null, 1);
            }
            let value = decode_binary_temporal_value(field_type, &data[1..=len]);
            (value, 1 + len)
        }

        // Variable-length types with length-encoded prefix
        FieldType::Decimal
        | FieldType::NewDecimal
        | FieldType::VarChar
        | FieldType::VarString
        | FieldType::String
        | FieldType::Enum
        | FieldType::Set
        | FieldType::TinyBlob
        | FieldType::MediumBlob
        | FieldType::LongBlob
        | FieldType::Blob
        | FieldType::Json
        | FieldType::Geometry
        | FieldType::Bit => {
            let (str_len, prefix_len) = read_lenenc_int(data);
            if str_len == 0 && prefix_len == 0 {
                return (Value::Null, 0);
            }
            let total_len = prefix_len + str_len;
            if data.len() < total_len {
                return (Value::Null, prefix_len);
            }
            let str_data = &data[prefix_len..total_len];
            let value = match field_type {
                // TEXT/BLOB and CHAR/VARCHAR/BINARY/VARBINARY: the charset decides.
                FieldType::TinyBlob
                | FieldType::MediumBlob
                | FieldType::LongBlob
                | FieldType::Blob
                | FieldType::VarChar
                | FieldType::VarString
                | FieldType::String
                | FieldType::Enum
                | FieldType::Set => text_or_bytes(str_data, charset),
                FieldType::Geometry | FieldType::Bit => Value::Bytes(str_data.to_vec()),
                FieldType::Json => {
                    let text = String::from_utf8_lossy(str_data);
                    serde_json::from_str(&text)
                        .map_or_else(|_| Value::Bytes(str_data.to_vec()), Value::Json)
                }
                _ => Value::Text(String::from_utf8_lossy(str_data).into_owned()),
            };
            (value, total_len)
        }

        // Null type
        FieldType::Null => (Value::Null, 0),
    }
}

/// Read a length-encoded integer from data.
///
/// Returns (value, bytes consumed).
fn read_lenenc_int(data: &[u8]) -> (usize, usize) {
    if data.is_empty() {
        return (0, 0);
    }
    match data[0] {
        0..=250 => (data[0] as usize, 1),
        0xFC => {
            if data.len() < 3 {
                return (0, 1);
            }
            let val = u16::from_le_bytes([data[1], data[2]]) as usize;
            (val, 3)
        }
        0xFD => {
            if data.len() < 4 {
                return (0, 1);
            }
            let val = u32::from_le_bytes([data[1], data[2], data[3], 0]) as usize;
            (val, 4)
        }
        0xFE => {
            if data.len() < 9 {
                return (0, 1);
            }
            let val = u64::from_le_bytes([
                data[1], data[2], data[3], data[4], data[5], data[6], data[7], data[8],
            ]) as usize;
            (val, 9)
        }
        // 0xFB is NULL indicator, 0xFF is error - both handled by the exhaustive match above
        251..=255 => (0, 1),
    }
}

/// Encode bytes with a length prefix.
fn encode_length_prefixed_bytes(data: &[u8]) -> Vec<u8> {
    let len = data.len();
    let mut result = Vec::with_capacity(len + 9);

    if len < 251 {
        result.push(len as u8);
    } else if len < 0x10000 {
        result.push(0xFC);
        result.extend_from_slice(&(len as u16).to_le_bytes());
    } else if len < 0x0100_0000 {
        result.push(0xFD);
        result.push((len & 0xFF) as u8);
        result.push(((len >> 8) & 0xFF) as u8);
        result.push(((len >> 16) & 0xFF) as u8);
    } else {
        result.push(0xFE);
        result.extend_from_slice(&(len as u64).to_le_bytes());
    }

    result.extend_from_slice(data);
    result
}

/// Escape a string for use in MySQL text protocol.
///
/// This escapes special characters to prevent SQL injection.
fn escape_string(s: &str) -> String {
    let mut result = String::with_capacity(s.len() + 2);
    result.push('\'');
    for ch in s.chars() {
        match ch {
            '\'' => result.push_str("''"),
            '\\' => result.push_str("\\\\"),
            '\0' => result.push_str("\\0"),
            '\n' => result.push_str("\\n"),
            '\r' => result.push_str("\\r"),
            '\x1a' => result.push_str("\\Z"), // Ctrl+Z
            _ => result.push(ch),
        }
    }
    result.push('\'');
    result
}

/// Escape bytes for use in MySQL text protocol.
fn escape_bytes(data: &[u8]) -> String {
    let mut result = String::with_capacity(data.len() * 2 + 3);
    result.push_str("X'");
    for byte in data {
        result.push_str(&format!("{byte:02X}"));
    }
    result.push('\'');
    result
}

/// Format a sqlmodel Value for use in MySQL text protocol SQL.
///
/// This converts a Value to a properly escaped SQL literal string.
pub fn format_value_for_sql(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        Value::TinyInt(i) => i.to_string(),
        Value::SmallInt(i) => i.to_string(),
        Value::Int(i) => i.to_string(),
        Value::BigInt(i) => i.to_string(),
        // Exponent form (`1e300`, `-5e-1`): a plain decimal expansion such as
        // `1000...000` (301 digits for 1e300) is an *exact* numeric literal to
        // MySQL, which caps it at DECIMAL's 65 digits and stored 1e65.
        Value::Float(f) => {
            if f.is_nan() {
                "NULL".to_string()
            } else if f.is_infinite() {
                if f.is_sign_positive() {
                    "1e308".to_string() // Close to infinity
                } else {
                    "-1e308".to_string()
                }
            } else {
                format!("{f:e}")
            }
        }
        Value::Double(f) => {
            if f.is_nan() {
                "NULL".to_string()
            } else if f.is_infinite() {
                if f.is_sign_positive() {
                    "1e308".to_string()
                } else {
                    "-1e308".to_string()
                }
            } else {
                format!("{f:e}")
            }
        }
        Value::Decimal(s) => s.clone(),
        Value::Text(s) => escape_string(s),
        Value::Bytes(b) => escape_bytes(b),
        Value::Json(j) => escape_string(&j.to_string()),
        // Temporal payloads are integers (days / microseconds); MySQL needs the
        // ISO text form. Rendering the raw integer made every DATE insert through
        // the text protocol fail with "Incorrect date value: '-25567'".
        Value::Date(d) => format!("'{}'", sqlmodel_core::value::iso_date(*d)),
        Value::Time(t) => format!("'{}'", sqlmodel_core::value::iso_time(*t)),
        Value::Timestamp(t) | Value::TimestampTz(t) => {
            format!(
                "'{}'",
                sqlmodel_core::value::iso_timestamp(*t).replacen('T', " ", 1)
            )
        }
        Value::Uuid(u) => escape_bytes(u),
        Value::Array(arr) => {
            // MySQL doesn't have native arrays, encode as JSON
            let json = sqlmodel_core::value::array_json_text(arr);
            escape_string(&json)
        }
        Value::Default => "DEFAULT".to_string(),
    }
}

/// Interpolate parameters into a SQL query string.
///
/// Replaces `$1`, `$2`, etc. placeholders with properly escaped values.
/// Also supports `?` placeholders (MySQL style) - replaced in order.
pub fn interpolate_params(sql: &str, params: &[Value]) -> String {
    if params.is_empty() {
        return sql.to_string();
    }

    let mut result = String::with_capacity(sql.len() + params.len() * 20);
    let mut chars = sql.chars().peekable();
    let mut param_index = 0;

    while let Some(ch) = chars.next() {
        match ch {
            // MySQL-style ? placeholder
            '?' => {
                if param_index < params.len() {
                    result.push_str(&format_value_for_sql(&params[param_index]));
                    param_index += 1;
                } else {
                    result.push('?');
                }
            }
            // PostgreSQL-style $N placeholder
            '$' => {
                let mut num_str = String::new();
                while let Some(&next_ch) = chars.peek() {
                    if next_ch.is_ascii_digit() {
                        num_str.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                }
                if num_str.is_empty() {
                    result.push('$');
                } else if let Ok(n) = num_str.parse::<usize>() {
                    if n > 0 && n <= params.len() {
                        result.push_str(&format_value_for_sql(&params[n - 1]));
                    } else {
                        result.push('$');
                        result.push_str(&num_str);
                    }
                } else {
                    result.push('$');
                    result.push_str(&num_str);
                }
            }
            // Handle string literals (don't replace placeholders inside)
            '\'' => {
                result.push(ch);
                while let Some(next_ch) = chars.next() {
                    result.push(next_ch);
                    if next_ch == '\'' {
                        // Check for escaped quote
                        if chars.peek() == Some(&'\'') {
                            result.push(chars.next().unwrap());
                        } else {
                            break;
                        }
                    }
                }
            }
            // Handle double-quoted identifiers
            '"' => {
                result.push(ch);
                while let Some(next_ch) = chars.next() {
                    result.push(next_ch);
                    if next_ch == '"' {
                        if chars.peek() == Some(&'"') {
                            result.push(chars.next().unwrap());
                        } else {
                            break;
                        }
                    }
                }
            }
            // Handle backtick identifiers (MySQL-specific)
            '`' => {
                result.push(ch);
                while let Some(next_ch) = chars.next() {
                    result.push(next_ch);
                    if next_ch == '`' {
                        if chars.peek() == Some(&'`') {
                            result.push(chars.next().unwrap());
                        } else {
                            break;
                        }
                    }
                }
            }
            _ => result.push(ch),
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `utf8mb4_0900_ai_ci`, the MySQL 8 default collation.
    const UTF8MB4: u16 = 255;

    fn row_column(name: &str, column_type: FieldType, charset: u16, flags: u16) -> ColumnDef {
        ColumnDef {
            catalog: "def".into(),
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            name: name.into(),
            org_name: name.into(),
            charset,
            column_length: 0,
            column_type,
            flags,
            decimals: 0,
        }
    }

    #[test]
    fn complete_rows_preserve_unsigned_text_binary_empty_and_zero_time_values() {
        let columns = [
            row_column("id", FieldType::LongLong, BINARY_CHARSET, column_flags::UNSIGNED),
            row_column("text", FieldType::Blob, UTF8MB4, 0),
            row_column("bytes", FieldType::Blob, BINARY_CHARSET, 0),
            row_column("time", FieldType::Time, BINARY_CHARSET, 0),
        ];
        let mut text = vec![20];
        text.extend_from_slice(b"18446744073709551615");
        text.extend_from_slice(&[0, 3, 0xfb, 0xff, 0, 8]);
        text.extend_from_slice(b"00:00:00");
        let mut binary = vec![0, 0];
        binary.extend_from_slice(&u64::MAX.to_le_bytes());
        binary.extend_from_slice(&[0, 3, 0xfb, 0xff, 0, 0]);
        for row in [
            decode_text_row(&text, &columns).unwrap(),
            decode_binary_row(&binary, &columns).unwrap(),
        ] {
            assert_eq!(
                row.get_by_name("id"),
                Some(&Value::Decimal("18446744073709551615".into()))
            );
            assert_eq!(row.get_by_name("text"), Some(&Value::Text(String::new())));
            assert_eq!(row.get_by_name("bytes"), Some(&Value::Bytes(vec![0xfb, 0xff, 0])));
            assert_eq!(row.get_by_name("time"), Some(&Value::Text("00:00:00".into())));
        }
    }

    #[test]
    fn row_decoders_reject_incomplete_fields_without_inventing_nulls() {
        let columns = [
            row_column("v", FieldType::Long, BINARY_CHARSET, 0),
            row_column("w", FieldType::VarString, UTF8MB4, 0),
        ];
        assert!(decode_text_row(&[1, b'7'], &columns).is_err());
        assert!(decode_text_row(&[1, b'7', 3, b'x'], &columns).is_err());
        assert!(decode_text_row(&[1, b'7', 0, 0], &columns).is_err());
        assert!(decode_binary_row(&[0], &columns).is_err());
        assert!(decode_binary_row(&[0, 0, 7, 0, 0, 0], &columns).is_err());
        assert!(decode_binary_row(&[0, 0, 7, 0, 0, 0, 3, b'x'], &columns).is_err());
        assert!(decode_binary_row(&[0, 0, 7, 0, 0, 0, 0xfb], &columns).is_err());
        assert!(decode_binary_row(&[0, 0, 7, 0, 0, 0, 0, 0], &columns).is_err());

        for row in [
            decode_text_row(&[0xfb, 0], &columns).unwrap(),
            decode_binary_row(&[0, 0x04, 0], &columns).unwrap(),
        ] {
            assert_eq!(row.get_by_name("v"), Some(&Value::Null));
            assert_eq!(row.get_by_name("w"), Some(&Value::Text(String::new())));
        }
        // Value conversion has separate semantics from framing. Preserve a
        // complete but nonnumeric text value rather than calling it a bad packet.
        let row = decode_text_row(&[1, b'x', 0], &columns).unwrap();
        assert_eq!(row.get_by_name("v"), Some(&Value::Text("x".into())));
    }

    /// Unsigned columns above the signed range must not come back negative,
    /// in either protocol (found 2026-09 by the binary-protocol integration
    /// test: `BIGINT UNSIGNED` max read as -1).
    #[test]
    fn unsigned_integers_are_widened_not_wrapped() {
        // Text protocol.
        assert_eq!(
            decode_text_value(FieldType::Tiny, b"200", true, UTF8MB4),
            Value::SmallInt(200)
        );
        assert_eq!(
            decode_text_value(FieldType::Short, b"65535", true, UTF8MB4),
            Value::Int(65535)
        );
        assert_eq!(
            decode_text_value(FieldType::Long, b"4294967295", true, UTF8MB4),
            Value::BigInt(4_294_967_295)
        );
        assert_eq!(
            decode_text_value(FieldType::LongLong, b"42", true, UTF8MB4),
            Value::BigInt(42)
        );
        assert_eq!(
            decode_text_value(FieldType::LongLong, b"18446744073709551615", true, UTF8MB4),
            Value::Decimal("18446744073709551615".to_string())
        );
        // Signed columns are unchanged.
        assert_eq!(
            decode_text_value(FieldType::Tiny, b"-56", false, UTF8MB4),
            Value::TinyInt(-56)
        );

        // Binary protocol.
        assert_eq!(
            decode_binary_value_with_len(&[200], FieldType::Tiny, true, UTF8MB4),
            (Value::SmallInt(200), 1)
        );
        assert_eq!(
            decode_binary_value_with_len(&[200], FieldType::Tiny, false, UTF8MB4),
            (Value::TinyInt(-56), 1)
        );
        assert_eq!(
            decode_binary_value_with_len(&[0xFF, 0xFF], FieldType::Short, true, UTF8MB4),
            (Value::Int(65535), 2)
        );
        assert_eq!(
            decode_binary_value_with_len(&[0xFF; 4], FieldType::Long, true, UTF8MB4),
            (Value::BigInt(4_294_967_295), 4)
        );
        assert_eq!(
            decode_binary_value_with_len(&[0xFF; 8], FieldType::LongLong, true, UTF8MB4),
            (Value::Decimal("18446744073709551615".to_string()), 8)
        );
        assert_eq!(
            decode_binary_value_with_len(&[0xFF; 8], FieldType::LongLong, false, UTF8MB4),
            (Value::BigInt(-1), 8)
        );
    }

    #[test]
    fn temporal_values_render_as_iso_literals_in_text_protocol() {
        assert_eq!(format_value_for_sql(&Value::Date(-25_567)), "'1900-01-01'");
        assert_eq!(
            format_value_for_sql(&Value::Time(86_399_999_999)),
            "'23:59:59.999999'"
        );
        assert_eq!(
            format_value_for_sql(&Value::Timestamp(1_710_498_030_123_456)),
            "'2024-03-15 10:20:30.123456'"
        );
        assert_eq!(
            format_value_for_sql(&Value::TimestampTz(0)),
            "'1970-01-01 00:00:00'"
        );
    }

    #[test]
    fn float_literals_use_exponent_form_so_mysql_keeps_them_approximate() {
        // 1e300 written out is a 301-digit exact literal, which MySQL caps at 65 digits.
        assert_eq!(format_value_for_sql(&Value::Double(1e300)), "1e300");
        assert_eq!(format_value_for_sql(&Value::Double(-2.25)), "-2.25e0");
        assert_eq!(format_value_for_sql(&Value::Float(-0.5)), "-5e-1");
        assert_eq!(format_value_for_sql(&Value::Double(0.0)), "0e0");
        assert_eq!(format_value_for_sql(&Value::Double(f64::NAN)), "NULL");
    }

    #[test]
    fn text_and_blob_are_told_apart_by_charset_not_wire_type() {
        // TEXT columns arrive as MYSQL_TYPE_BLOB with a text charset.
        assert_eq!(
            decode_text_value(FieldType::Blob, b"hero", false, UTF8MB4),
            Value::Text("hero".into())
        );
        assert_eq!(
            decode_binary_value(FieldType::LongBlob, b"CHECK (age >= 0)", false, UTF8MB4),
            Value::Text("CHECK (age >= 0)".into())
        );
        // A real BLOB has the binary charset and must stay bytes, even if it is
        // valid UTF-8.
        assert_eq!(
            decode_text_value(FieldType::Blob, b"hero", false, BINARY_CHARSET),
            Value::Bytes(b"hero".to_vec())
        );
        // VARBINARY is MYSQL_TYPE_VAR_STRING + binary charset; VARCHAR is text.
        assert_eq!(
            decode_binary_value(
                FieldType::VarString,
                &[0xFF, 0x00, 0x7F],
                false,
                BINARY_CHARSET
            ),
            Value::Bytes(vec![0xFF, 0x00, 0x7F])
        );
        assert_eq!(
            decode_text_value(FieldType::VarString, b"Alice", false, UTF8MB4),
            Value::Text("Alice".into())
        );
        // Length-prefixed binary-protocol row values follow the same rule.
        let mut frame = vec![4u8];
        frame.extend_from_slice(b"hero");
        assert_eq!(
            decode_binary_value_with_len(&frame, FieldType::Blob, false, UTF8MB4),
            (Value::Text("hero".into()), 5)
        );
        assert_eq!(
            decode_binary_value_with_len(&frame, FieldType::Blob, false, BINARY_CHARSET),
            (Value::Bytes(b"hero".to_vec()), 5)
        );
        // Geometry and BIT are bytes regardless of charset.
        assert_eq!(
            decode_text_value(FieldType::Bit, &[0b0000_0101], false, UTF8MB4),
            Value::Bytes(vec![0b0000_0101])
        );
    }

    #[test]
    fn test_escape_string() {
        assert_eq!(escape_string("hello"), "'hello'");
        assert_eq!(escape_string("it's"), "'it''s'");
        assert_eq!(escape_string("a\\b"), "'a\\\\b'");
        assert_eq!(escape_string("line\nbreak"), "'line\\nbreak'");
    }

    #[test]
    fn test_format_value() {
        assert_eq!(format_value_for_sql(&Value::Null), "NULL");
        assert_eq!(format_value_for_sql(&Value::Int(42)), "42");
        assert_eq!(
            format_value_for_sql(&Value::Text("hello".to_string())),
            "'hello'"
        );
        assert_eq!(format_value_for_sql(&Value::Bool(true)), "TRUE");
    }

    #[test]
    fn test_interpolate_params_question_mark() {
        let sql = "SELECT * FROM users WHERE id = ? AND name = ?";
        let params = vec![Value::Int(1), Value::Text("Alice".to_string())];
        let result = interpolate_params(sql, &params);
        assert_eq!(
            result,
            "SELECT * FROM users WHERE id = 1 AND name = 'Alice'"
        );
    }

    #[test]
    fn test_interpolate_params_dollar() {
        let sql = "SELECT * FROM users WHERE id = $1 AND name = $2";
        let params = vec![Value::Int(1), Value::Text("Alice".to_string())];
        let result = interpolate_params(sql, &params);
        assert_eq!(
            result,
            "SELECT * FROM users WHERE id = 1 AND name = 'Alice'"
        );
    }

    #[test]
    fn test_interpolate_no_replace_in_string() {
        let sql = "SELECT * FROM users WHERE name = '$1' AND id = ?";
        let params = vec![Value::Int(42)];
        let result = interpolate_params(sql, &params);
        assert_eq!(result, "SELECT * FROM users WHERE name = '$1' AND id = 42");
    }

    #[test]
    fn test_field_type_from_u8() {
        assert_eq!(FieldType::from_u8(0x01), FieldType::Tiny);
        assert_eq!(FieldType::from_u8(0x03), FieldType::Long);
        assert_eq!(FieldType::from_u8(0x08), FieldType::LongLong);
        assert_eq!(FieldType::from_u8(0xFC), FieldType::Blob);
        assert_eq!(FieldType::from_u8(0xF5), FieldType::Json);
    }

    #[test]
    fn test_field_type_categories() {
        assert!(FieldType::Tiny.is_integer());
        assert!(FieldType::Long.is_integer());
        assert!(FieldType::LongLong.is_integer());

        assert!(FieldType::Float.is_float());
        assert!(FieldType::Double.is_float());

        assert!(FieldType::Decimal.is_decimal());
        assert!(FieldType::NewDecimal.is_decimal());

        assert!(FieldType::VarChar.is_string());
        assert!(FieldType::String.is_string());

        assert!(FieldType::Blob.is_blob());
        assert!(FieldType::TinyBlob.is_blob());

        assert!(FieldType::Date.is_temporal());
        assert!(FieldType::DateTime.is_temporal());
        assert!(FieldType::Timestamp.is_temporal());
    }

    #[test]
    fn test_decode_text_integer() {
        let val = decode_text_value(FieldType::Long, b"42", false, UTF8MB4);
        assert!(matches!(val, Value::Int(42)));

        let val = decode_text_value(FieldType::LongLong, b"-100", false, UTF8MB4);
        assert!(matches!(val, Value::BigInt(-100)));
    }

    #[test]
    #[allow(clippy::approx_constant)]
    fn test_decode_text_float() {
        let val = decode_text_value(FieldType::Double, b"3.14", false, UTF8MB4);
        assert!(matches!(val, Value::Double(f) if (f - 3.14).abs() < 0.001));
    }

    #[test]
    fn test_decode_text_string() {
        let val = decode_text_value(FieldType::VarChar, b"hello", false, UTF8MB4);
        assert!(matches!(val, Value::Text(s) if s == "hello"));
    }

    #[test]
    fn test_decode_text_date_to_value_date() {
        let val = decode_text_value(FieldType::Date, b"2024-02-29", false, UTF8MB4);
        let expected_days = ymd_to_days_since_unix_epoch(2024, 2, 29).unwrap();
        assert_eq!(val, Value::Date(expected_days));
    }

    #[test]
    fn test_decode_text_date_zero_preserved_as_text() {
        let val = decode_text_value(FieldType::Date, b"0000-00-00", false, UTF8MB4);
        assert_eq!(val, Value::Text("0000-00-00".to_string()));
    }

    #[test]
    fn test_decode_text_time_to_value_time() {
        // 25:00:00.000001 (text protocol can emit hours > 23)
        let val = decode_text_value(FieldType::Time, b"25:00:00.000001", false, UTF8MB4);
        let expected = (25_i64 * 3600_i64) * 1_000_000_i64 + 1;
        assert_eq!(val, Value::Time(expected));
    }

    #[test]
    fn test_decode_text_time_negative_to_value_time() {
        let val = decode_text_value(FieldType::Time, b"-01:02:03.4", false, UTF8MB4);
        // Fractional seconds are right-padded to 6 digits: ".4" -> 400_000 us.
        let expected = -(((3600_i64 + 2 * 60 + 3) * 1_000_000_i64) + 400_000_i64);
        assert_eq!(val, Value::Time(expected));
    }

    #[test]
    fn test_decode_text_time_zero_preserved_as_text() {
        let val = decode_text_value(FieldType::Time, b"00:00:00", false, UTF8MB4);
        assert_eq!(val, Value::Text("00:00:00".to_string()));
    }

    #[test]
    fn test_decode_text_datetime_to_value_timestamp() {
        let val = decode_text_value(
            FieldType::DateTime,
            b"2020-01-02 03:04:05.000006",
            false,
            UTF8MB4,
        );

        let days = i64::from(ymd_to_days_since_unix_epoch(2020, 1, 2).unwrap());
        let tod_us = ((3_i64 * 3600 + 4 * 60 + 5) * 1_000_000) + 6;
        let expected = days * 86_400 * 1_000_000 + tod_us;
        assert_eq!(val, Value::Timestamp(expected));
    }

    #[test]
    fn test_decode_text_timestamp_zero_preserved_as_text() {
        let val = decode_text_value(FieldType::Timestamp, b"0000-00-00 00:00:00", false, UTF8MB4);
        assert_eq!(val, Value::Text("0000-00-00 00:00:00".to_string()));
    }

    #[test]
    fn test_decode_binary_tiny() {
        let val = decode_binary_value(FieldType::Tiny, &[42], false, UTF8MB4);
        assert!(matches!(val, Value::TinyInt(42)));

        let val = decode_binary_value(FieldType::Tiny, &[255u8], true, UTF8MB4);
        assert!(matches!(val, Value::TinyInt(-1))); // 255u8 as i8 = -1

        let val = decode_binary_value(FieldType::Tiny, &[255], false, UTF8MB4);
        assert!(matches!(val, Value::TinyInt(-1)));
    }

    #[test]
    fn test_decode_binary_long() {
        let val = decode_binary_value(FieldType::Long, &[0x2A, 0x00, 0x00, 0x00], false, UTF8MB4);
        assert!(matches!(val, Value::Int(42)));
    }

    #[test]
    #[allow(clippy::approx_constant)]
    fn test_decode_binary_double() {
        let pi_bytes = 3.14159_f64.to_le_bytes();
        let val = decode_binary_value(FieldType::Double, &pi_bytes, false, UTF8MB4);
        assert!(matches!(val, Value::Double(f) if (f - 3.14159).abs() < 0.00001));
    }

    #[test]
    fn test_decode_binary_date_with_len_to_value_date() {
        // 2024-02-29
        let mut buf = Vec::new();
        buf.push(4);
        buf.extend_from_slice(&2024_u16.to_le_bytes());
        buf.push(2);
        buf.push(29);

        let (val, consumed) = decode_binary_value_with_len(&buf, FieldType::Date, false, UTF8MB4);
        assert_eq!(consumed, 5);

        let expected_days = ymd_to_days_since_unix_epoch(2024, 2, 29).unwrap();
        assert_eq!(val, Value::Date(expected_days));
    }

    #[test]
    fn test_decode_binary_time_with_len_to_value_time() {
        // +1 day 02:03:04.000005
        let mut buf = Vec::new();
        buf.push(12);
        buf.push(0); // positive
        buf.extend_from_slice(&1_u32.to_le_bytes());
        buf.push(2);
        buf.push(3);
        buf.push(4);
        buf.extend_from_slice(&5_u32.to_le_bytes());

        let (val, consumed) = decode_binary_value_with_len(&buf, FieldType::Time, false, UTF8MB4);
        assert_eq!(consumed, 13);

        let total_seconds = (24_i64 + 2) * 3600 + 3 * 60 + 4;
        let expected = total_seconds * 1_000_000 + 5;
        assert_eq!(val, Value::Time(expected));
    }

    #[test]
    fn test_decode_binary_datetime_with_len_to_value_timestamp() {
        // 2020-01-02 03:04:05.000006
        let mut buf = Vec::new();
        buf.push(11);
        buf.extend_from_slice(&2020_u16.to_le_bytes());
        buf.push(1);
        buf.push(2);
        buf.push(3);
        buf.push(4);
        buf.push(5);
        buf.extend_from_slice(&6_u32.to_le_bytes());

        let (val, consumed) =
            decode_binary_value_with_len(&buf, FieldType::DateTime, false, UTF8MB4);
        assert_eq!(consumed, 12);

        let days = i64::from(ymd_to_days_since_unix_epoch(2020, 1, 2).unwrap());
        let tod_us = ((3_i64 * 3600 + 4 * 60 + 5) * 1_000_000) + 6;
        let expected = days * 86_400 * 1_000_000 + tod_us;
        assert_eq!(val, Value::Timestamp(expected));
    }

    #[test]
    fn test_column_flags() {
        let col = ColumnDef {
            catalog: "def".to_string(),
            schema: "test".to_string(),
            table: "users".to_string(),
            org_table: "users".to_string(),
            name: "id".to_string(),
            org_name: "id".to_string(),
            charset: 33,
            column_length: 11,
            column_type: FieldType::Long,
            flags: column_flags::NOT_NULL
                | column_flags::PRIMARY_KEY
                | column_flags::AUTO_INCREMENT
                | column_flags::UNSIGNED,
            decimals: 0,
        };

        assert!(col.is_not_null());
        assert!(col.is_primary_key());
        assert!(col.is_auto_increment());
        assert!(col.is_unsigned());
        assert!(!col.is_binary());
    }

    #[test]
    fn test_encode_length_prefixed() {
        // Short string
        let result = encode_length_prefixed_bytes(b"hello");
        assert_eq!(result[0], 5);
        assert_eq!(&result[1..], b"hello");

        // Empty
        let result = encode_length_prefixed_bytes(b"");
        assert_eq!(result, vec![0]);
    }
}
