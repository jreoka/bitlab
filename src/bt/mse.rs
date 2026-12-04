use anyhow::{bail, Result};
use bytes::{BufMut, BytesMut};
use rand::RngCore;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::metainfo::Id20;

/// BitTorrent MSE/PE 768-bit Diffie-Hellman prime P (big-endian, 96 bytes).
const DH_P_BYTES: [u8; 96] = [
    0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xC9, 0x0F, 0xDA, 0xA2, 0x21, 0x68, 0xC2, 0x34,
    0xC4, 0xC6, 0x62, 0x8B, 0x80, 0xDC, 0x1C, 0xD1, 0x29, 0x02, 0x4E, 0x08, 0x8A, 0x67, 0xCC, 0x74,
    0x02, 0x0B, 0xBE, 0xA6, 0x3B, 0x13, 0x9B, 0x22, 0x51, 0x4A, 0x08, 0x79, 0x8E, 0x34, 0x04, 0xDD,
    0xEF, 0x95, 0x19, 0xB3, 0xCD, 0x3A, 0x43, 0x1B, 0x30, 0x2B, 0x0A, 0x6D, 0xF2, 0x5F, 0x14, 0x37,
    0x4F, 0xE1, 0x35, 0x6D, 0x6D, 0x51, 0xC2, 0x45, 0xE4, 0x85, 0xB5, 0x76, 0x62, 0x5E, 0x7E, 0xC6,
    0xF4, 0x4C, 0x42, 0xE9, 0xA6, 0x3A, 0x36, 0x21, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x05, 0x63,
];

const VC: [u8; 8] = [0u8; 8];
const CRYPTO_PLAINTEXT: u32 = 0x01;
const CRYPTO_RC4: u32 = 0x02;
const MAX_PAD_LEN: usize = 512;

/// 768-bit unsigned integer in little-endian u64 limbs (12 limbs = 768 bits).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct U768([u64; 12]);

impl U768 {
    const ZERO: Self = Self([0; 12]);
    const ONE: Self = Self([1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    const TWO: Self = Self([2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);

    fn from_be_bytes(b: &[u8; 96]) -> Self {
        let mut limbs = [0u64; 12];
        for i in 0..12 {
            let off = (11 - i) * 8;
            limbs[i] = u64::from_be_bytes(b[off..off + 8].try_into().unwrap());
        }
        Self(limbs)
    }

    fn to_be_bytes(self) -> [u8; 96] {
        let mut out = [0u8; 96];
        for i in 0..12 {
            let off = (11 - i) * 8;
            out[off..off + 8].copy_from_slice(&self.0[i].to_be_bytes());
        }
        out
    }

    fn cmp_ge(&self, other: &Self) -> bool {
        for i in (0..12).rev() {
            if self.0[i] != other.0[i] {
                return self.0[i] > other.0[i];
            }
        }
        true
    }

    fn sub_in_place(&mut self, other: &Self) {
        let mut borrow = 0u64;
        for i in 0..12 {
            let (d1, b1) = self.0[i].overflowing_sub(other.0[i]);
            let (d2, b2) = d1.overflowing_sub(borrow);
            self.0[i] = d2;
            borrow = (b1 as u64) + (b2 as u64);
        }
    }

    fn mul_mod(&self, other: &Self, modulus: &Self) -> Self {
        // Schoolbook 12x12 -> 24 limbs, then reduce bit-by-bit from bit 1535 down to 0.
        let mut prod = [0u64; 24];
        for i in 0..12 {
            let mut carry = 0u128;
            let a = self.0[i] as u128;
            for j in 0..12 {
                let cur = prod[i + j] as u128 + a * (other.0[j] as u128) + carry;
                prod[i + j] = cur as u64;
                carry = cur >> 64;
            }
            prod[i + 12] = carry as u64;
        }

        // Shift-and-subtract modular reduction (1536 -> 768 bits).
        let mut rem = Self::ZERO;
        for limb_idx in (0..24).rev() {
            let limb = prod[limb_idx];
            if limb == 0 && rem == Self::ZERO {
                continue;
            }
            for bit in (0..64).rev() {
                // rem = (rem << 1) | bit_val, then if overflow || rem >= modulus { rem -= modulus }
                let mut carry = (limb >> bit) & 1;
                for r in &mut rem.0 {
                    let next_carry = *r >> 63;
                    *r = (*r << 1) | carry;
                    carry = next_carry;
                }
                if carry != 0 || rem.cmp_ge(modulus) {
                    rem.sub_in_place(modulus);
                }
            }
        }
        rem
    }

    fn pow_mod_exp_bytes(&self, exp_be: &[u8], modulus: &Self) -> Self {
        let mut base = *self;
        while base.cmp_ge(modulus) {
            base.sub_in_place(modulus);
        }
        let mut acc = Self::ONE;
        for &byte in exp_be {
            for bit in (0..8).rev() {
                acc = acc.mul_mod(&acc, modulus);
                if (byte >> bit) & 1 != 0 {
                    acc = acc.mul_mod(&base, modulus);
                }
            }
        }
        acc
    }
}

/// RC4 stream cipher (with 1024-byte initial keystream drop per MSE/PE spec).
#[derive(Clone)]
pub struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    pub fn new_mse(key: &[u8; 20]) -> Self {
        let mut s = [0u8; 256];
        for (idx, slot) in s.iter_mut().enumerate() {
            *slot = idx as u8;
        }
        let mut j = 0u8;
        for i in 0..256usize {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        let mut rc4 = Self { s, i: 0, j: 0 };
        let mut discard = [0u8; 1024];
        rc4.apply_keystream(&mut discard);
        rc4
    }

    pub fn apply_keystream(&mut self, data: &mut [u8]) {
        for b in data.iter_mut() {
            self.i = self.i.wrapping_add(1);
            self.j = self.j.wrapping_add(self.s[self.i as usize]);
            self.s.swap(self.i as usize, self.j as usize);
            let k = self.s[self.s[self.i as usize].wrapping_add(self.s[self.j as usize]) as usize];
            *b ^= k;
        }
    }
}

fn sha1_parts(parts: &[&[u8]]) -> [u8; 20] {
    let mut h = Sha1::new();
    for p in parts {
        h.update(p);
    }
    h.finalize().into()
}

fn derive_keys(secret: &[u8; 96], skey: &[u8; 20]) -> ([u8; 20], [u8; 20]) {
    let key_a = sha1_parts(&[b"keyA", secret, skey]);
    let key_b = sha1_parts(&[b"keyB", secret, skey]);
    (key_a, key_b)
}

pub struct MseNegotiated {
    pub rc4_read: Option<Rc4>,
    pub rc4_write: Option<Rc4>,
    pub leftover_plain: BytesMut,
}

pub struct MseInboundNegotiated {
    pub info_hash: Id20,
    pub rc4_read: Option<Rc4>,
    pub rc4_write: Option<Rc4>,
    pub leftover_plain: BytesMut,
}

/// Performs an outbound MSE/PE initiator handshake, piggybacking `initial_payload`
/// (the 68-byte BitTorrent handshake) inside `IA` to avoid an extra RTT.
pub async fn initiator_handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    info_hash: Id20,
    initial_payload: &[u8],
) -> Result<MseNegotiated> {
    let p = U768::from_be_bytes(&DH_P_BYTES);
    let mut xa = [0u8; 20]; // 160-bit private key per MSE spec
    rand::rng().fill_bytes(&mut xa);
    xa[0] |= 0x80; // ensure non-zero high bit

    let pub_a = U768::TWO.pow_mod_exp_bytes(&xa, &p).to_be_bytes();

    // 1. Send PubKeyA + short random PadA (0..=16 bytes).
    let mut rng_byte = [0u8; 1];
    rand::rng().fill_bytes(&mut rng_byte);
    let pad_a_len = (rng_byte[0] as usize) % 17;
    let mut msg1 = Vec::with_capacity(96 + pad_a_len);
    msg1.extend_from_slice(&pub_a);
    if pad_a_len > 0 {
        let start = msg1.len();
        msg1.resize(start + pad_a_len, 0);
        rand::rng().fill_bytes(&mut msg1[start..]);
    }
    stream.write_all(&msg1).await?;
    stream.flush().await?;

    // 2. Read PubKeyB (96 bytes).
    let mut pub_b_bytes = [0u8; 96];
    stream.read_exact(&mut pub_b_bytes).await?;
    let pub_b = U768::from_be_bytes(&pub_b_bytes);
    let secret = pub_b.pow_mod_exp_bytes(&xa, &p).to_be_bytes();

    let (key_a, key_b) = derive_keys(&secret, &info_hash.0);
    let mut enc_a = Rc4::new_mse(&key_a);
    let mut dec_b = Rc4::new_mse(&key_b);

    // 3. Send HASH('req1', S) || (HASH('req2', SKEY) ^ HASH('req3', S)) || ENCRYPT_A(VC || crypto_provide || len(PadC) || PadC || len(IA) || IA).
    let req1 = sha1_parts(&[b"req1", &secret]);
    let req2 = sha1_parts(&[b"req2", &info_hash.0]);
    let req3 = sha1_parts(&[b"req3", &secret]);
    let mut req2_xor_req3 = [0u8; 20];
    for i in 0..20 {
        req2_xor_req3[i] = req2[i] ^ req3[i];
    }

    let mut enc_part = BytesMut::with_capacity(8 + 4 + 2 + 2 + initial_payload.len());
    enc_part.extend_from_slice(&VC);
    enc_part.put_u32(CRYPTO_PLAINTEXT | CRYPTO_RC4);
    enc_part.put_u16(0); // PadC len = 0
    enc_part.put_u16(initial_payload.len() as u16);
    enc_part.extend_from_slice(initial_payload);
    enc_a.apply_keystream(&mut enc_part);

    let mut msg3 = Vec::with_capacity(40 + enc_part.len());
    msg3.extend_from_slice(&req1);
    msg3.extend_from_slice(&req2_xor_req3);
    msg3.extend_from_slice(&enc_part);
    stream.write_all(&msg3).await?;
    stream.flush().await?;

    // 4. Synchronize on ENCRYPT_B(VC) within PadB (up to 512 bytes) + 8 bytes.
    let mut vc_probe = dec_b.clone();
    let mut expected_vc = VC;
    vc_probe.apply_keystream(&mut expected_vc);

    let mut sync_buf = BytesMut::with_capacity(MAX_PAD_LEN + 64);
    let vc_pos = loop {
        if sync_buf.len() >= 8 {
            if let Some(pos) = find_subslice(&sync_buf, &expected_vc) {
                break pos;
            }
        }
        if sync_buf.len() > MAX_PAD_LEN + 8 {
            bail!("mse initiator failed to sync on responder VC");
        }
        let n = stream.read_buf(&mut sync_buf).await?;
        if n == 0 {
            bail!("mse initiator EOF before VC sync");
        }
    };

    // Drop PadB + VC, advancing dec_b past VC (8 bytes).
    let _ = sync_buf.split_to(vc_pos + 8);
    let mut vc_skip = [0u8; 8];
    dec_b.apply_keystream(&mut vc_skip);

    // Ensure at least 6 bytes (crypto_select[4] + len(PadD)[2]) are available.
    while sync_buf.len() < 6 {
        let n = stream.read_buf(&mut sync_buf).await?;
        if n == 0 {
            bail!("mse initiator EOF reading crypto_select");
        }
    }
    let mut hdr = [0u8; 6];
    hdr.copy_from_slice(&sync_buf.split_to(6));
    dec_b.apply_keystream(&mut hdr);
    let crypto_select = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
    let pad_d_len = u16::from_be_bytes([hdr[4], hdr[5]]) as usize;
    if pad_d_len > MAX_PAD_LEN {
        bail!("mse initiator invalid PadD len {pad_d_len}");
    }

    while sync_buf.len() < pad_d_len {
        let n = stream.read_buf(&mut sync_buf).await?;
        if n == 0 {
            bail!("mse initiator EOF reading PadD");
        }
    }
    if pad_d_len > 0 {
        let mut pad_d = sync_buf.split_to(pad_d_len);
        dec_b.apply_keystream(&mut pad_d);
    }

    let use_rc4 = if (crypto_select & CRYPTO_RC4) != 0 {
        true
    } else if (crypto_select & CRYPTO_PLAINTEXT) != 0 {
        false
    } else {
        bail!("mse initiator unsupported crypto_select {crypto_select:#x}");
    };

    // Decrypt any leftover bytes already buffered from the peer if RC4 was selected.
    if use_rc4 && !sync_buf.is_empty() {
        dec_b.apply_keystream(&mut sync_buf);
    }

    Ok(MseNegotiated {
        rc4_read: use_rc4.then_some(dec_b),
        rc4_write: use_rc4.then_some(enc_a),
        leftover_plain: sync_buf,
    })
}

/// Performs an inbound MSE/PE responder handshake given the first `initial_bytes` already read
/// from the socket and the list of active torrent `info_hashes`.
pub async fn responder_handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    initial_bytes: &[u8],
    known_hashes: &[Id20],
) -> Result<MseInboundNegotiated> {
    if known_hashes.is_empty() {
        bail!("no active torrents for inbound mse");
    }

    let mut buf = BytesMut::with_capacity(MAX_PAD_LEN + 160);
    buf.extend_from_slice(initial_bytes);
    while buf.len() < 96 {
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            bail!("mse responder EOF reading PubKeyA");
        }
    }
    let mut pub_a_bytes = [0u8; 96];
    pub_a_bytes.copy_from_slice(&buf.split_to(96));

    let p = U768::from_be_bytes(&DH_P_BYTES);
    let mut xb = [0u8; 20];
    rand::rng().fill_bytes(&mut xb);
    xb[0] |= 0x80;

    let pub_b = U768::TWO.pow_mod_exp_bytes(&xb, &p).to_be_bytes();
    stream.write_all(&pub_b).await?;
    stream.flush().await?;

    let pub_a = U768::from_be_bytes(&pub_a_bytes);
    let secret = pub_a.pow_mod_exp_bytes(&xb, &p).to_be_bytes();

    // Synchronize on HASH('req1', S) within PadA (up to 512 bytes) + 20 bytes.
    let req1 = sha1_parts(&[b"req1", &secret]);
    let req1_pos = loop {
        if buf.len() >= 20 {
            if let Some(pos) = find_subslice(&buf, &req1) {
                break pos;
            }
        }
        if buf.len() > MAX_PAD_LEN + 20 {
            bail!("mse responder failed to sync on req1");
        }
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            bail!("mse responder EOF waiting for req1");
        }
    };
    let _ = buf.split_to(req1_pos + 20);

    // Read HASH('req2', SKEY) ^ HASH('req3', S) (20 bytes).
    while buf.len() < 20 {
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            bail!("mse responder EOF reading req2^req3");
        }
    }
    let mut xored = [0u8; 20];
    xored.copy_from_slice(&buf.split_to(20));

    let req3 = sha1_parts(&[b"req3", &secret]);
    let mut target_req2 = [0u8; 20];
    for i in 0..20 {
        target_req2[i] = xored[i] ^ req3[i];
    }

    let matched_ih = known_hashes
        .iter()
        .copied()
        .find(|ih| sha1_parts(&[b"req2", &ih.0]) == target_req2)
        .ok_or_else(|| anyhow::anyhow!("mse responder unknown info_hash"))?;

    let (key_a, key_b) = derive_keys(&secret, &matched_ih.0);
    let mut dec_a = Rc4::new_mse(&key_a);
    let mut enc_b = Rc4::new_mse(&key_b);

    // Read ENCRYPT_A(VC[8] || crypto_provide[4] || len(PadC)[2]).
    while buf.len() < 14 {
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            bail!("mse responder EOF reading VC/crypto_provide");
        }
    }
    let mut hdr = [0u8; 14];
    hdr.copy_from_slice(&buf.split_to(14));
    dec_a.apply_keystream(&mut hdr);
    if hdr[0..8] != VC {
        bail!("mse responder VC mismatch");
    }
    let crypto_provide = u32::from_be_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]);
    let pad_c_len = u16::from_be_bytes([hdr[12], hdr[13]]) as usize;
    if pad_c_len > MAX_PAD_LEN {
        bail!("mse responder invalid PadC len {pad_c_len}");
    }

    while buf.len() < pad_c_len + 2 {
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            bail!("mse responder EOF reading PadC/len(IA)");
        }
    }
    if pad_c_len > 0 {
        let mut pad_c = buf.split_to(pad_c_len);
        dec_a.apply_keystream(&mut pad_c);
    }
    let mut ia_len_b = [0u8; 2];
    ia_len_b.copy_from_slice(&buf.split_to(2));
    dec_a.apply_keystream(&mut ia_len_b);
    let ia_len = u16::from_be_bytes(ia_len_b) as usize;

    while buf.len() < ia_len {
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            bail!("mse responder EOF reading IA");
        }
    }
    let mut ia = buf.split_to(ia_len);
    dec_a.apply_keystream(&mut ia);

    // Prefer RC4 if offered, otherwise plaintext.
    let (crypto_select, use_rc4) = if (crypto_provide & CRYPTO_RC4) != 0 {
        (CRYPTO_RC4, true)
    } else if (crypto_provide & CRYPTO_PLAINTEXT) != 0 {
        (CRYPTO_PLAINTEXT, false)
    } else {
        bail!("mse responder unsupported crypto_provide {crypto_provide:#x}");
    };

    let mut reply = BytesMut::with_capacity(8 + 4 + 2);
    reply.extend_from_slice(&VC);
    reply.put_u32(crypto_select);
    reply.put_u16(0); // PadD len = 0
    enc_b.apply_keystream(&mut reply);
    stream.write_all(&reply).await?;
    stream.flush().await?;

    // Decrypt any remaining buffered bytes after IA if RC4 was selected.
    if use_rc4 && !buf.is_empty() {
        dec_a.apply_keystream(&mut buf);
    }
    let mut leftover_plain = BytesMut::with_capacity(ia.len() + buf.len());
    leftover_plain.extend_from_slice(&ia);
    leftover_plain.extend_from_slice(&buf);

    Ok(MseInboundNegotiated {
        info_hash: matched_ih,
        rc4_read: use_rc4.then_some(dec_a),
        rc4_write: use_rc4.then_some(enc_b),
        leftover_plain,
    })
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dh_768_commutativity() {
        let p = U768::from_be_bytes(&DH_P_BYTES);
        let xa = [0x91u8; 20];
        let xb = [0xA7u8; 20];
        let pub_a = U768::TWO.pow_mod_exp_bytes(&xa, &p);
        let pub_b = U768::TWO.pow_mod_exp_bytes(&xb, &p);
        let s1 = pub_b.pow_mod_exp_bytes(&xa, &p);
        let s2 = pub_a.pow_mod_exp_bytes(&xb, &p);
        assert_eq!(s1, s2);
        assert_ne!(s1, U768::ZERO);
        assert_ne!(s1, U768::ONE);
    }

    #[tokio::test]
    async fn test_mse_initiator_responder_roundtrip_with_ia() {
        let ih = Id20::from_hex("0123456789abcdef0123456789abcdef01234567").unwrap();
        let ia_payload = b"BitTorrent-handshake-payload-68-bytes-padded-0123456789abcdefghijklm";
        let (mut cli, mut srv) = tokio::io::duplex(64 * 1024);

        let (init_res, resp_res) = tokio::join!(
            async {
                let mut neg = initiator_handshake(&mut cli, ih, ia_payload).await.unwrap();
                assert!(neg.rc4_read.is_some());
                assert!(neg.rc4_write.is_some());
                let mut msg = b"hello-encrypted".to_vec();
                neg.rc4_write.as_mut().unwrap().apply_keystream(&mut msg);
                cli.write_all(&msg).await.unwrap();
                cli.flush().await.unwrap();
                let mut reply = [0u8; 14];
                cli.read_exact(&mut reply).await.unwrap();
                neg.rc4_read.as_mut().unwrap().apply_keystream(&mut reply);
                assert_eq!(&reply, b"world-response");
                neg
            },
            async {
                let mut first = [0u8; 20];
                srv.read_exact(&mut first).await.unwrap();
                let mut neg = responder_handshake(&mut srv, &first, &[ih]).await.unwrap();
                assert_eq!(neg.info_hash, ih);
                assert!(neg.rc4_read.is_some());
                assert!(neg.rc4_write.is_some());
                assert_eq!(&neg.leftover_plain[..ia_payload.len()], ia_payload);

                let mut got = vec![0u8; 15];
                let already = neg.leftover_plain.len() - ia_payload.len();
                let take_from_buf = already.min(15);
                got[..take_from_buf]
                    .copy_from_slice(&neg.leftover_plain[ia_payload.len()..ia_payload.len() + take_from_buf]);
                if take_from_buf < 15 {
                    srv.read_exact(&mut got[take_from_buf..]).await.unwrap();
                    neg.rc4_read
                        .as_mut()
                        .unwrap()
                        .apply_keystream(&mut got[take_from_buf..]);
                }
                assert_eq!(&got, b"hello-encrypted");

                let mut rep = b"world-response".to_vec();
                neg.rc4_write.as_mut().unwrap().apply_keystream(&mut rep);
                srv.write_all(&rep).await.unwrap();
                srv.flush().await.unwrap();
                neg
            }
        );

        assert!(init_res.rc4_read.is_some());
        assert_eq!(resp_res.info_hash, ih);
    }
}
