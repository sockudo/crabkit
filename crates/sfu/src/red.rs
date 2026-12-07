//! RFC 2198 redundant audio data (RED), as WebRTC sends Opus in it.
//!
//! A RED payload is a list of block headers then the blocks: each redundant
//! block's header is 4 bytes (F=1, block PT, timestamp offset, length), the
//! primary's is 1 byte (F=0, block PT) and its data runs to the end.

/// The primary (newest) block of a RED payload: its block payload type and
/// data. `None` if the headers are cut short or their lengths overrun the
/// payload.
pub fn primary(payload: &[u8]) -> Option<(u8, &[u8])> {
    let mut at = 0;
    let mut redundant = 0usize;
    loop {
        let first = *payload.get(at)?;
        if first & 0x80 == 0 {
            let data = payload.get(at + 1 + redundant..)?;
            return Some((first & 0x7f, data));
        }
        let h = payload.get(at..at + 4)?;
        redundant += (usize::from(h[2] & 0x03) << 8) | usize::from(h[3]);
        at += 4;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn primary_after_one_redundant_block() {
        // block PT 111, ts offset 960, 3 bytes of redundancy; primary PT 111
        let p = [0x80 | 111, 0x03, 0xc0, 3, 111, 1, 2, 3, 9, 8, 7, 6];
        assert_eq!(primary(&p), Some((111, &[9u8, 8, 7, 6][..])));
    }

    #[test]
    fn primary_only() {
        let p = [111, 0xf8, 0xff, 0xfe];
        assert_eq!(primary(&p), Some((111, &[0xf8u8, 0xff, 0xfe][..])));
    }

    #[test]
    fn several_redundant_blocks_and_ten_bit_lengths() {
        let mut p = vec![
            0x80 | 111,
            0x07,
            0x81,
            0x00,
            0x80 | 111,
            0x03,
            0xc1,
            0x02,
            111,
        ];
        p.extend(std::iter::repeat_n(1u8, 0x100 + 0x102));
        p.extend([5, 5]);
        assert_eq!(primary(&p), Some((111, &[5u8, 5][..])));
    }

    #[test]
    fn malformed_is_rejected() {
        assert_eq!(primary(&[]), None, "empty");
        assert_eq!(primary(&[0x80 | 111, 0x03, 0xc0]), None, "cut-short header");
        assert_eq!(
            primary(&[0x80 | 111, 0x03, 0xc0, 9, 111, 1, 2]),
            None,
            "length overruns"
        );
        assert_eq!(
            primary(&[0x80 | 111, 0x03, 0xc0, 0]),
            None,
            "no primary header"
        );
    }

    #[test]
    fn empty_primary() {
        assert_eq!(
            primary(&[0x80 | 111, 0, 0, 1, 111, 7]),
            Some((111, &[][..]))
        );
    }
}
