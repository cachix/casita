//! Bounds-checked binary primitives with format-owned error reporting.

pub(crate) fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_len_prefixed(output: &mut Vec<u8>, bytes: &[u8]) {
    put_u64(output, bytes.len() as u64);
    output.extend_from_slice(bytes);
}

/// Failures common to binary cursors. Formats map these to their own errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadError {
    UnexpectedEof,
    LengthOverflow,
    TrailingBytes,
}

/// A cursor over borrowed bytes. Count limits and canonical rules belong to
/// the format; this reader only checks slicing, widths, and complete consumption.
pub(crate) struct Reader<'a, E> {
    bytes: &'a [u8],
    pos: usize,
    error: fn(ReadError) -> E,
}

impl<'a, E> Reader<'a, E> {
    pub(crate) fn new(bytes: &'a [u8], error: fn(ReadError) -> E) -> Self {
        Self {
            bytes,
            pos: 0,
            error,
        }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len() - self.pos
    }

    pub(crate) fn read(&mut self, len: usize) -> Result<&'a [u8], E> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| (self.error)(ReadError::LengthOverflow))?;
        let bytes = self
            .bytes
            .get(self.pos..end)
            .ok_or_else(|| (self.error)(ReadError::UnexpectedEof))?;
        self.pos = end;
        Ok(bytes)
    }

    pub(crate) fn read_u8(&mut self) -> Result<u8, E> {
        Ok(self.read(1)?[0])
    }

    pub(crate) fn read_array<const N: usize>(&mut self) -> Result<[u8; N], E> {
        Ok(self.read(N)?.try_into().expect("requested exact width"))
    }

    pub(crate) fn read_u64(&mut self) -> Result<u64, E> {
        Ok(u64::from_le_bytes(self.read_array()?))
    }

    pub(crate) fn read_len_prefixed(&mut self) -> Result<&'a [u8], E> {
        let len = usize::try_from(self.read_u64()?)
            .map_err(|_| (self.error)(ReadError::LengthOverflow))?;
        self.read(len)
    }

    pub(crate) fn finish(&self) -> Result<(), E> {
        if self.remaining() == 0 {
            Ok(())
        } else {
            Err((self.error)(ReadError::TrailingBytes))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_reads_preserve_position_and_distinguish_overflow_from_truncation() {
        let mut reader = Reader::new(b"ab", |error| error);
        assert_eq!(reader.read_u8(), Ok(b'a'));
        assert_eq!(reader.read(usize::MAX), Err(ReadError::LengthOverflow));
        assert_eq!(reader.read_array::<2>(), Err(ReadError::UnexpectedEof));
        assert_eq!(reader.finish(), Err(ReadError::TrailingBytes));
        assert_eq!(reader.read_u8(), Ok(b'b'));
        assert_eq!(reader.finish(), Ok(()));
    }
}
