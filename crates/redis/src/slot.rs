//! Redis Cluster key/channel hash slots.

/// Number of hash slots in a Redis Cluster.
pub(crate) const SLOTS: u16 = 16384;

const fn crc16_table() -> [u16; 256] {
    let mut table = [0u16; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = (i as u16) << 8;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 0x8000 != 0 { (crc << 1) ^ 0x1021 } else { crc << 1 };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

static CRC16: [u16; 256] = crc16_table();

/// CRC16/XMODEM (poly 0x1021, init 0), the checksum Redis Cluster uses.
fn crc16(bytes: &[u8]) -> u16 {
    bytes.iter().fold(0u16, |crc, &b| (crc << 8) ^ CRC16[usize::from((crc >> 8) as u8 ^ b)])
}

/// Hash slot of a key or (sharded) channel name, as Redis computes it: when
/// the key contains `{` followed later by `}` with at least one byte between,
/// only the bytes between the first `{` and the first `}` after it are
/// hashed (the hash tag); otherwise the whole key is.
pub fn hash_slot(key: &[u8]) -> u16 {
    let hashed = key
        .iter()
        .position(|&b| b == b'{')
        .and_then(|open| {
            let rest = &key[open + 1..];
            rest.iter().position(|&b| b == b'}').filter(|&len| len > 0).map(|len| &rest[..len])
        })
        .unwrap_or(key);
    crc16(hashed) % SLOTS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_slots() {
        assert_eq!(crc16(b"123456789"), 0x31C3);
        assert_eq!(hash_slot(b"foo"), 12182);
        assert_eq!(hash_slot(b"bar"), 5061);
        assert_eq!(hash_slot(b"123456789"), 12739);
        assert_eq!(hash_slot(b""), 0);
    }

    #[test]
    fn hash_tags() {
        assert_eq!(hash_slot(b"{user1000}.following"), hash_slot(b"{user1000}.followers"));
        assert_eq!(hash_slot(b"{user1000}.following"), hash_slot(b"user1000"));
        assert_eq!(hash_slot(b"a{b}c"), hash_slot(b"b"));
        // empty tag: the whole key is hashed
        assert_eq!(hash_slot(b"{}x"), crc16(b"{}x") % SLOTS);
        assert_ne!(hash_slot(b"{}x"), hash_slot(b"x"));
        // only the first `{` and the first `}` after it count
        assert_eq!(hash_slot(b"foo{{bar}}"), hash_slot(b"{bar"));
        assert_eq!(hash_slot(b"foo{bar}{zap}"), hash_slot(b"bar"));
        // unterminated tag: whole key
        assert_eq!(hash_slot(b"foo{bar"), crc16(b"foo{bar") % SLOTS);
        assert_eq!(hash_slot(b"{"), crc16(b"{") % SLOTS);
        assert_eq!(hash_slot(b"}{"), crc16(b"}{") % SLOTS);
    }

    #[test]
    fn matches_redis_rs() {
        use redis::cluster_routing::Slot;
        for k in [&b"foo"[..], b"a{b}c", b"{}x", b"{user1000}.x", b"livekit:rpc|x|y", b"\xff\x00{\x01}"] {
            assert_eq!(Slot::new(hash_slot(k)), Some(Slot::for_key(k)), "{k:?}");
        }
    }
}
