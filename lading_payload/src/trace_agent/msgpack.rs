//! `MessagePack` writing helpers for the hand-encoded trace formats.
//!
//! v0.5 spans are positional arrays of dictionary references and v0.7 payloads
//! are assembled from separately encoded chunks, so neither maps onto a single
//! serde value. These helpers write the pieces directly and report the size of
//! container headers, which lets generators fill a block exactly without
//! re-encoding it.

use std::io;

use crate::Error;

/// Write a `MessagePack` array header for `len` elements.
pub(super) fn write_array_len(out: &mut Vec<u8>, len: usize) -> Result<(), Error> {
    let len = u32::try_from(len).map_err(|_| Error::Serialize)?;
    rmp::encode::write_array_len(out, len).map_err(io::Error::from)?;
    Ok(())
}

/// Write a `MessagePack` map header for `len` entries.
pub(super) fn write_map_len(out: &mut Vec<u8>, len: usize) -> Result<(), Error> {
    let len = u32::try_from(len).map_err(|_| Error::Serialize)?;
    rmp::encode::write_map_len(out, len).map_err(io::Error::from)?;
    Ok(())
}

/// Write a `MessagePack` string.
pub(super) fn write_str(out: &mut Vec<u8>, value: &str) -> Result<(), Error> {
    rmp::encode::write_str(out, value).map_err(io::Error::from)?;
    Ok(())
}

/// Write an unsigned integer in its smallest `MessagePack` encoding.
pub(super) fn write_uint(out: &mut Vec<u8>, value: u64) -> Result<(), Error> {
    rmp::encode::write_uint(out, value).map_err(io::Error::from)?;
    Ok(())
}

/// Write a signed integer in its smallest `MessagePack` encoding.
pub(super) fn write_sint(out: &mut Vec<u8>, value: i64) -> Result<(), Error> {
    rmp::encode::write_sint(out, value).map_err(io::Error::from)?;
    Ok(())
}

/// Write a 64-bit float.
pub(super) fn write_f64(out: &mut Vec<u8>, value: f64) -> Result<(), Error> {
    rmp::encode::write_f64(out, value).map_err(io::Error::from)?;
    Ok(())
}

/// Return the encoded size of an array header for `len` elements.
pub(super) fn array_header_len(len: usize) -> usize {
    if len < 16 {
        1
    } else if u16::try_from(len).is_ok() {
        3
    } else {
        5
    }
}

/// Return the encoded size of a string of `len` bytes, header included.
pub(super) fn str_len(len: usize) -> usize {
    let header = if len < 32 {
        1
    } else if u8::try_from(len).is_ok() {
        2
    } else if u16::try_from(len).is_ok() {
        3
    } else {
        5
    };
    header + len
}

#[cfg(test)]
mod test {
    use proptest::prelude::*;

    use super::{array_header_len, str_len, write_array_len, write_str};

    proptest! {
        /// For all len: array_header_len(len) equals the size rmp writes for that header.
        #[test]
        fn array_header_len_matches_encoding(len in 0usize..200_000) {
            let mut out = Vec::new();
            write_array_len(&mut out, len)?;
            prop_assert_eq!(out.len(), array_header_len(len));
        }

        /// For all strings s: str_len(s.len()) equals the size rmp writes for s.
        #[test]
        fn str_len_matches_encoding(len in 0usize..70_000) {
            let value = "x".repeat(len);
            let mut out = Vec::new();
            write_str(&mut out, &value)?;
            prop_assert_eq!(out.len(), str_len(len));
        }
    }
}
