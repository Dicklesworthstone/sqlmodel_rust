//! MySQL packet reading utilities.
//!
//! This module provides utilities for reading MySQL protocol data types
//! including length-encoded integers and strings.

#![allow(clippy::cast_possible_truncation)]

use crate::protocol::{EofPacket, ErrPacket, OkPacket, PacketHeader};
use crate::types::FieldType;

/// A reader for MySQL protocol data.
#[derive(Debug)]
pub struct PacketReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> PacketReader<'a> {
    /// Create a new reader from a byte slice.
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    /// Get remaining bytes in the buffer.
    pub fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    /// Check if we've reached the end of the data.
    pub fn is_empty(&self) -> bool {
        self.pos >= self.data.len()
    }

    /// Peek at the next byte without advancing.
    pub fn peek(&self) -> Option<u8> {
        self.data.get(self.pos).copied()
    }

    /// Read a single byte.
    pub fn read_u8(&mut self) -> Option<u8> {
        let byte = self.data.get(self.pos)?;
        self.pos += 1;
        Some(*byte)
    }

    /// Read a u16 (little-endian).
    pub fn read_u16_le(&mut self) -> Option<u16> {
        if self.remaining() < 2 {
            return None;
        }
        let value = u16::from_le_bytes([self.data[self.pos], self.data[self.pos + 1]]);
        self.pos += 2;
        Some(value)
    }

    /// Read a u24 (little-endian, 3 bytes).
    pub fn read_u24_le(&mut self) -> Option<u32> {
        if self.remaining() < 3 {
            return None;
        }
        let value = u32::from(self.data[self.pos])
            | (u32::from(self.data[self.pos + 1]) << 8)
            | (u32::from(self.data[self.pos + 2]) << 16);
        self.pos += 3;
        Some(value)
    }

    /// Read a u32 (little-endian).
    pub fn read_u32_le(&mut self) -> Option<u32> {
        if self.remaining() < 4 {
            return None;
        }
        let value = u32::from_le_bytes([
            self.data[self.pos],
            self.data[self.pos + 1],
            self.data[self.pos + 2],
            self.data[self.pos + 3],
        ]);
        self.pos += 4;
        Some(value)
    }

    /// Read a u64 (little-endian).
    pub fn read_u64_le(&mut self) -> Option<u64> {
        if self.remaining() < 8 {
            return None;
        }
        let value = u64::from_le_bytes([
            self.data[self.pos],
            self.data[self.pos + 1],
            self.data[self.pos + 2],
            self.data[self.pos + 3],
            self.data[self.pos + 4],
            self.data[self.pos + 5],
            self.data[self.pos + 6],
            self.data[self.pos + 7],
        ]);
        self.pos += 8;
        Some(value)
    }

    /// Read a length-encoded integer.
    ///
    /// MySQL uses a variable-length integer encoding:
    /// - 0x00-0xFA: 1-byte value
    /// - 0xFC: 2-byte value follows
    /// - 0xFD: 3-byte value follows
    /// - 0xFE: 8-byte value follows
    /// - 0xFB: NULL (special case for length-encoded strings)
    pub fn read_lenenc_int(&mut self) -> Option<u64> {
        let first = self.read_u8()?;
        match first {
            0x00..=0xFA => Some(u64::from(first)),
            0xFC => self.read_u16_le().map(u64::from),
            0xFD => self.read_u24_le().map(u64::from),
            0xFE => self.read_u64_le(),
            0xFB => None, // NULL marker
            0xFF => None, // Reserved/error
        }
    }

    /// Read a length-encoded string.
    pub fn read_lenenc_string(&mut self) -> Option<String> {
        let len = usize::try_from(self.read_lenenc_int()?).ok()?;
        self.read_string(len)
    }

    /// Read a length-encoded byte slice.
    pub fn read_lenenc_bytes(&mut self) -> Option<Vec<u8>> {
        let len = usize::try_from(self.read_lenenc_int()?).ok()?;
        self.read_bytes(len).map(|b| b.to_vec())
    }

    /// Visit every text field, distinguishing SQL NULL from an invalid frame.
    /// Only a complete row with exactly the advertised column count succeeds.
    pub(crate) fn read_text_row(
        &mut self,
        column_count: usize,
        mut consume: impl FnMut(usize, Option<&'a [u8]>),
    ) -> Result<(), &'static str> {
        if column_count == 0 || column_count > self.remaining() {
            return Err("Invalid MySQL text row field count");
        }
        for index in 0..column_count {
            let value = if self.peek() == Some(0xFB) {
                self.skip(1);
                None
            } else {
                let length = self
                    .read_lenenc_int()
                    .and_then(|length| usize::try_from(length).ok())
                    .ok_or("Invalid MySQL text row field length")?;
                Some(
                    self.read_bytes(length)
                        .ok_or("Truncated MySQL text row field")?,
                )
            };
            consume(index, value);
        }
        if !self.is_empty() {
            return Err("Trailing bytes in MySQL text row");
        }
        Ok(())
    }

    /// Visit binary fields with their wire prefixes intact for type decoding.
    /// NULLs come exclusively from the bitmap; missing bytes are never NULLs.
    pub(crate) fn read_binary_row(
        &mut self,
        types: impl ExactSizeIterator<Item = FieldType>,
        mut consume: impl FnMut(usize, Option<&'a [u8]>),
    ) -> Result<(), &'static str> {
        let column_count = types.len();
        if column_count == 0 || self.read_u8() != Some(0x00) {
            return Err("Invalid MySQL binary row header");
        }
        let bitmap_length = column_count
            .checked_add(2)
            .ok_or("Invalid MySQL binary row field count")?
            .div_ceil(8);
        let bitmap = self
            .read_bytes(bitmap_length)
            .ok_or("Truncated MySQL binary row NULL bitmap")?;
        for (index, field_type) in types.enumerate() {
            let bit = index + 2;
            let value = if bitmap[bit / 8] & (1 << (bit % 8)) != 0 {
                None
            } else {
                if field_type == FieldType::Null {
                    return Err("MySQL NULL field missing its binary row NULL bit");
                }
                Some(
                    self.read_binary_field(field_type)
                        .ok_or("Invalid or truncated MySQL binary row field")?,
                )
            };
            consume(index, value);
        }
        if !self.is_empty() {
            return Err("Trailing bytes in MySQL binary row");
        }
        Ok(())
    }

    fn read_binary_field(&mut self, field_type: FieldType) -> Option<&'a [u8]> {
        let start = self.pos;
        let length = match field_type {
            FieldType::Tiny => 1,
            FieldType::Short | FieldType::Year => 2,
            FieldType::Long | FieldType::Int24 | FieldType::Float => 4,
            FieldType::LongLong | FieldType::Double => 8,
            FieldType::Date
            | FieldType::NewDate
            | FieldType::DateTime
            | FieldType::Timestamp
            | FieldType::DateTime2
            | FieldType::Timestamp2 => match self.read_u8()? {
                length @ (0 | 4 | 7 | 11) => usize::from(length),
                _ => return None,
            },
            FieldType::Time | FieldType::Time2 => match self.read_u8()? {
                length @ (0 | 8 | 12) => usize::from(length),
                _ => return None,
            },
            FieldType::Null => return None,
            _ => usize::try_from(self.read_lenenc_int()?).ok()?,
        };
        self.read_bytes(length)?;
        Some(&self.data[start..self.pos])
    }

    /// Read a null-terminated string.
    pub fn read_null_string(&mut self) -> Option<String> {
        let start = self.pos;
        while self.pos < self.data.len() && self.data[self.pos] != 0 {
            self.pos += 1;
        }
        let s = String::from_utf8_lossy(&self.data[start..self.pos]).into_owned();
        // Skip the null terminator
        if self.pos < self.data.len() {
            self.pos += 1;
        }
        Some(s)
    }

    /// Read a fixed-length string.
    pub fn read_string(&mut self, len: usize) -> Option<String> {
        let bytes = self.read_bytes(len)?;
        Some(String::from_utf8_lossy(bytes).into_owned())
    }

    /// Read remaining data as a string.
    pub fn read_rest_string(&mut self) -> String {
        let s = String::from_utf8_lossy(&self.data[self.pos..]).into_owned();
        self.pos = self.data.len();
        s
    }

    /// Read a fixed number of bytes.
    pub fn read_bytes(&mut self, len: usize) -> Option<&'a [u8]> {
        if self.remaining() < len {
            return None;
        }
        let bytes = &self.data[self.pos..self.pos + len];
        self.pos += len;
        Some(bytes)
    }

    /// Read remaining bytes.
    pub fn read_rest(&mut self) -> &'a [u8] {
        let rest = &self.data[self.pos..];
        self.pos = self.data.len();
        rest
    }

    /// Skip a number of bytes.
    pub fn skip(&mut self, n: usize) -> bool {
        if self.remaining() >= n {
            self.pos += n;
            true
        } else {
            false
        }
    }

    /// Read a packet header from raw bytes.
    pub fn read_packet_header(&mut self) -> Option<PacketHeader> {
        if self.remaining() < 4 {
            return None;
        }
        let mut header_bytes = [0u8; 4];
        header_bytes.copy_from_slice(&self.data[self.pos..self.pos + 4]);
        self.pos += 4;
        Some(PacketHeader::from_bytes(&header_bytes))
    }

    /// Parse an OK packet from the current position.
    ///
    /// OK packet format (protocol 4.1+):
    /// - 0x00 header (already consumed)
    /// - affected_rows: lenenc int
    /// - last_insert_id: lenenc int
    /// - status_flags: 2 bytes
    /// - warnings: 2 bytes
    /// - info: rest of packet (optional)
    pub fn parse_ok_packet(&mut self) -> Option<OkPacket> {
        // Skip the 0x00 marker if present
        if self.peek() == Some(0x00) {
            self.skip(1);
        }

        let affected_rows = self.read_lenenc_int()?;
        let last_insert_id = self.read_lenenc_int()?;
        let status_flags = self.read_u16_le()?;
        let warnings = self.read_u16_le()?;
        let info = if self.remaining() > 0 {
            self.read_rest_string()
        } else {
            String::new()
        };

        Some(OkPacket {
            affected_rows,
            last_insert_id,
            status_flags,
            warnings,
            info,
        })
    }

    /// Parse an Error packet from the current position.
    ///
    /// ERR packet format (protocol 4.1+):
    /// - 0xFF header (already consumed)
    /// - error_code: 2 bytes
    /// - '#' marker
    /// - sql_state: 5 bytes
    /// - error_message: rest of packet
    pub fn parse_err_packet(&mut self) -> Option<ErrPacket> {
        // Skip the 0xFF marker if present
        if self.peek() == Some(0xFF) {
            self.skip(1);
        }

        let error_code = self.read_u16_le()?;

        // Both drivers negotiate protocol 4.1. Its SQLSTATE marker and five
        // ASCII characters are mandatory: accepting a legacy/truncated ERR
        // here would falsely acknowledge an incomplete exchange as reusable.
        if self.read_u8()? != b'#' {
            return None;
        }
        let state_bytes = self.read_bytes(5)?;
        if !state_bytes
            .iter()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        {
            return None;
        }
        let sql_state = String::from_utf8(state_bytes.to_vec()).ok()?;

        let error_message = self.read_rest_string();

        Some(ErrPacket {
            error_code,
            sql_state,
            error_message,
        })
    }

    /// Parse an EOF packet from the current position.
    ///
    /// EOF packet format:
    /// - 0xFE header (already consumed)
    /// - warnings: 2 bytes
    /// - status_flags: 2 bytes
    pub fn parse_eof_packet(&mut self) -> Option<EofPacket> {
        // Skip the 0xFE marker if present
        if self.peek() == Some(0xFE) {
            self.skip(1);
        }

        let warnings = self.read_u16_le()?;
        let status_flags = self.read_u16_le()?;

        Some(EofPacket {
            warnings,
            status_flags,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_read_u8() {
        let mut reader = PacketReader::new(&[0x42, 0x43]);
        assert_eq!(reader.read_u8(), Some(0x42));
        assert_eq!(reader.read_u8(), Some(0x43));
        assert_eq!(reader.read_u8(), None);
    }

    #[test]
    fn test_read_u16_le() {
        let mut reader = PacketReader::new(&[0x34, 0x12]);
        assert_eq!(reader.read_u16_le(), Some(0x1234));
    }

    #[test]
    fn test_read_u24_le() {
        let mut reader = PacketReader::new(&[0x56, 0x34, 0x12]);
        assert_eq!(reader.read_u24_le(), Some(0x0012_3456));
    }

    #[test]
    fn test_read_u32_le() {
        let mut reader = PacketReader::new(&[0x78, 0x56, 0x34, 0x12]);
        assert_eq!(reader.read_u32_le(), Some(0x1234_5678));
    }

    #[test]
    fn test_read_u64_le() {
        let mut reader = PacketReader::new(&[0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08]);
        assert_eq!(reader.read_u64_le(), Some(0x0807_0605_0403_0201));
    }

    #[test]
    fn test_read_lenenc_int() {
        // 1-byte value
        let mut reader = PacketReader::new(&[0x42]);
        assert_eq!(reader.read_lenenc_int(), Some(0x42));

        // 2-byte value
        let mut reader = PacketReader::new(&[0xFC, 0x34, 0x12]);
        assert_eq!(reader.read_lenenc_int(), Some(0x1234));

        // 3-byte value
        let mut reader = PacketReader::new(&[0xFD, 0x56, 0x34, 0x12]);
        assert_eq!(reader.read_lenenc_int(), Some(0x0012_3456));

        // 8-byte value
        let mut reader = PacketReader::new(&[0xFE, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08]);
        assert_eq!(reader.read_lenenc_int(), Some(0x0807_0605_0403_0201));
    }

    #[test]
    fn test_read_null_string() {
        let mut reader = PacketReader::new(b"hello\0world\0");
        assert_eq!(reader.read_null_string(), Some("hello".to_string()));
        assert_eq!(reader.read_null_string(), Some("world".to_string()));
    }

    #[test]
    fn test_read_lenenc_string() {
        // Length-prefixed string
        let mut reader = PacketReader::new(&[0x05, b'h', b'e', b'l', b'l', b'o']);
        assert_eq!(reader.read_lenenc_string(), Some("hello".to_string()));
    }

    #[test]
    fn test_parse_ok_packet() {
        // OK packet: affected_rows=1, last_insert_id=42, status=2, warnings=0
        let data = [0x00, 0x01, 0x2A, 0x02, 0x00, 0x00, 0x00];
        let mut reader = PacketReader::new(&data);
        let ok = reader.parse_ok_packet().unwrap();
        assert_eq!(ok.affected_rows, 1);
        assert_eq!(ok.last_insert_id, 42);
        assert_eq!(ok.status_flags, 2);
        assert_eq!(ok.warnings, 0);
    }

    #[test]
    fn test_parse_err_packet() {
        // ERR packet: error_code=1045, sql_state=28000, message="Access denied"
        let mut data = vec![0xFF, 0x15, 0x04, b'#'];
        data.extend_from_slice(b"28000");
        data.extend_from_slice(b"Access denied");
        let mut reader = PacketReader::new(&data);
        let err = reader.parse_err_packet().unwrap();
        assert_eq!(err.error_code, 1045);
        assert_eq!(err.sql_state, "28000");
        assert_eq!(err.error_message, "Access denied");
    }

    #[test]
    fn error_packets_require_complete_protocol_41_sqlstate() {
        for bytes in [
            vec![0xff],
            vec![0xff, 0x28, 0x04],
            vec![0xff, 0x28, 0x04, b'x', b'4', b'2', b'0', b'0', b'0'],
            vec![0xff, 0x28, 0x04, b'#', b'4', b'2', b'0', b'0'],
            vec![0xff, 0x28, 0x04, b'#', b'H', b'Y', 0, b'0', b'0'],
            vec![0xff, 0x28, 0x04, b'#', 0xff, b'Y', b'0', b'0', b'0'],
        ] {
            assert!(
                PacketReader::new(&bytes).parse_err_packet().is_none(),
                "{bytes:?}"
            );
        }
        let packet = [0xff, 0x28, 0x04, b'#', b'H', b'Y', b'0', b'0', b'0'];
        let error = PacketReader::new(&packet).parse_err_packet().unwrap();
        assert_eq!(error.error_code, 1064);
        assert_eq!(error.sql_state, "HY000");
        assert!(error.error_message.is_empty());
    }

    #[test]
    fn test_parse_eof_packet() {
        // EOF packet: warnings=0, status=2
        let data = [0xFE, 0x00, 0x00, 0x02, 0x00];
        let mut reader = PacketReader::new(&data);
        let eof = reader.parse_eof_packet().unwrap();
        assert_eq!(eof.warnings, 0);
        assert_eq!(eof.status_flags, 2);
    }

    #[test]
    fn text_rows_preserve_null_empty_and_length_encoded_fields() {
        let bytes = [
            0xfb, 0, 0xfc, 1, 0, b'x', 0xfd, 2, 0, 0, 0xfb, 0xff, 0xfe, 1, 0, 0, 0, 0, 0, 0, 0,
            b'z',
        ];
        let mut fields = Vec::new();
        PacketReader::new(&bytes)
            .read_text_row(5, |_, field| fields.push(field.map(<[u8]>::to_vec)))
            .unwrap();
        assert_eq!(
            fields,
            vec![
                None,
                Some(vec![]),
                Some(b"x".to_vec()),
                Some(vec![0xfb, 0xff]),
                Some(b"z".to_vec()),
            ]
        );
    }

    #[test]
    fn text_rows_reject_missing_truncated_overflowing_and_extra_fields() {
        for bytes in [
            vec![],
            vec![1],
            vec![2, b'x'],
            vec![0xfc],
            vec![0xfc, 1],
            vec![0xfd, 1, 0],
            vec![0xfe, 1, 0, 0, 0, 0, 0, 0],
            vec![0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
            vec![0xff],
            vec![0, 0],
            vec![0xfb, 0],
        ] {
            assert!(
                PacketReader::new(&bytes)
                    .read_text_row(1, |_, _| {})
                    .is_err(),
                "malformed row {bytes:?}"
            );
        }
        assert!(PacketReader::new(&[0]).read_text_row(2, |_, _| {}).is_err());
        assert!(PacketReader::new(&[]).read_text_row(0, |_, _| {}).is_err());
    }

    #[test]
    fn binary_rows_respect_fixed_widths_and_bitmap_boundaries() {
        let types = [
            FieldType::Tiny,
            FieldType::Short,
            FieldType::Long,
            FieldType::Int24,
            FieldType::LongLong,
            FieldType::Float,
            FieldType::Double,
            FieldType::Year,
        ];
        let lengths = [1, 2, 4, 4, 8, 4, 8, 2];
        let mut bytes = vec![0, 0, 0];
        for length in lengths {
            bytes.extend(std::iter::repeat_n(0xfb, length));
        }
        let mut fields = Vec::new();
        PacketReader::new(&bytes)
            .read_binary_row(types.into_iter(), |_, field| {
                fields.push(field.map(<[u8]>::to_vec));
            })
            .unwrap();
        assert_eq!(fields, lengths.map(|length| Some(vec![0xfb; length])));
        for length in 0..bytes.len() {
            assert!(
                PacketReader::new(&bytes[..length])
                    .read_binary_row(types.into_iter(), |_, _| {})
                    .is_err(),
                "truncated fixed-width row at {length}"
            );
        }

        let mut fields = Vec::new();
        PacketReader::new(&[0, 0x04, 0x04, 7, 8, 9, 10, 11, 12, 13])
            .read_binary_row([FieldType::Tiny; 9].into_iter(), |_, field| {
                fields.push(field.map(<[u8]>::to_vec));
            })
            .unwrap();
        assert_eq!(fields.first(), Some(&None));
        assert_eq!(fields.last(), Some(&None));
        assert_eq!(
            &fields[1..8],
            &(7..=13).map(|v| Some(vec![v])).collect::<Vec<_>>()
        );
        PacketReader::new(&[0, 0xfc, 0x07])
            .read_binary_row([FieldType::Null; 9].into_iter(), |_, field| {
                assert!(field.is_none());
            })
            .unwrap();
    }

    #[test]
    fn binary_rows_reject_bad_header_bitmap_and_unmarked_nulls() {
        for bytes in [vec![], vec![1, 0], vec![0], vec![0, 0], vec![0, 4, 1]] {
            assert!(
                PacketReader::new(&bytes)
                    .read_binary_row([FieldType::Null].into_iter(), |_, _| {})
                    .is_err(),
                "malformed row {bytes:?}"
            );
        }
        assert!(
            PacketReader::new(&[0, 0xfc])
                .read_binary_row([FieldType::Null; 7].into_iter(), |_, _| {})
                .is_err()
        );
    }

    #[test]
    fn binary_rows_validate_temporal_lengths_without_reinterpreting_values() {
        for field_type in [
            FieldType::Date,
            FieldType::NewDate,
            FieldType::DateTime,
            FieldType::Timestamp,
            FieldType::DateTime2,
            FieldType::Timestamp2,
            FieldType::Time,
            FieldType::Time2,
        ] {
            for length in 0..=13 {
                let mut bytes = vec![0, 0, length];
                bytes.extend(std::iter::repeat_n(0, usize::from(length)));
                let result =
                    PacketReader::new(&bytes).read_binary_row([field_type].into_iter(), |_, _| {});
                let valid = if matches!(field_type, FieldType::Time | FieldType::Time2) {
                    matches!(length, 0 | 8 | 12)
                } else {
                    matches!(length, 0 | 4 | 7 | 11)
                };
                assert_eq!(result.is_ok(), valid, "{field_type:?} length {length}");
                if valid && length > 0 {
                    assert!(
                        PacketReader::new(&bytes[..bytes.len() - 1])
                            .read_binary_row([field_type].into_iter(), |_, _| {})
                            .is_err()
                    );
                }
            }
        }
    }

    #[test]
    fn binary_rows_keep_string_prefixes_and_reject_text_null_markers_or_overflows() {
        for prefix in [
            vec![0],
            vec![0xfc, 0, 0],
            vec![0xfd, 0, 0, 0],
            vec![0xfe, 0, 0, 0, 0, 0, 0, 0, 0],
        ] {
            let mut bytes = vec![0, 0];
            bytes.extend_from_slice(&prefix);
            let mut fields = Vec::new();
            PacketReader::new(&bytes)
                .read_binary_row([FieldType::VarString].into_iter(), |_, field| {
                    fields.push(field.map(<[u8]>::to_vec));
                })
                .unwrap();
            assert_eq!(fields, vec![Some(prefix)]);
        }
        for field in [
            vec![],
            vec![0xfb],
            vec![0xff],
            vec![3, b'x'],
            vec![0xfc, 0],
            vec![0xfd, 0, 0],
            vec![0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
            vec![0, 0],
        ] {
            let mut bytes = vec![0, 0];
            bytes.extend_from_slice(&field);
            assert!(
                PacketReader::new(&bytes)
                    .read_binary_row([FieldType::Blob].into_iter(), |_, _| {})
                    .is_err(),
                "malformed binary string {field:?}"
            );
        }
    }
}
