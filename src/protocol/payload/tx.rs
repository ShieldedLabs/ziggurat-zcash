//! Transaction-related types.

use std::{
    fmt,
    io::{self, Cursor, Read},
    sync::Arc,
};

use bytes::{Buf, BufMut};
use sha2::Digest;
use zebra_chain::{
    serialization::ZcashDeserialize,
    transaction::{Transaction, UnminedTxId},
};

use crate::protocol::payload::{
    codec::Codec,
    inv::{InvHash, WtxId},
    Hash,
};

/// A Zcash transaction, kept as raw bytes and parsed by `zebra-chain`.
///
/// A `tx` message that `zebra-chain` can't parse still decodes: [`Tx::transaction`] is `None`
/// and [`Tx::decode_error`] says why. The raw bytes are always kept.
#[derive(Clone)]
pub struct Tx {
    raw: Vec<u8>,
    parsed: Result<Arc<Transaction>, String>,
}

impl Tx {
    /// Parses raw transaction bytes. All bytes must belong to one transaction.
    pub fn from_raw(raw: Vec<u8>) -> Self {
        let mut cursor = Cursor::new(&raw[..]);
        let parsed = match Transaction::zcash_deserialize(&mut cursor) {
            Ok(_) if cursor.position() as usize != raw.len() => Err(format!(
                "{} trailing bytes",
                raw.len() - cursor.position() as usize
            )),
            Ok(tx) => Ok(Arc::new(tx)),
            Err(e) => Err(e.to_string()),
        };

        Self { raw, parsed }
    }

    /// Decodes a `tx` message payload. Takes all remaining bytes and never fails.
    pub fn decode_payload<B: Buf>(bytes: &mut B) -> Self {
        Self::from_raw(bytes.copy_to_bytes(bytes.remaining()).to_vec())
    }

    /// The serialized transaction.
    pub fn raw(&self) -> &[u8] {
        &self.raw
    }

    /// The parsed transaction, if `zebra-chain` could parse it.
    pub fn transaction(&self) -> Option<&Arc<Transaction>> {
        self.parsed.as_ref().ok()
    }

    /// Why `zebra-chain` could not parse the transaction.
    pub fn decode_error(&self) -> Option<&str> {
        self.parsed.as_ref().err().map(String::as_str)
    }

    /// The [`InvHash`] for this `Tx`: `MsgWtx` for V5 and later, `Tx` for older versions.
    ///
    /// An unparsed transaction gets the double SHA-256 of its bytes (the V1 to V4 txid).
    pub fn inv_hash(&self) -> InvHash {
        match self.transaction().map(|tx| tx.unmined_id()) {
            Some(UnminedTxId::Witnessed(wtx_id)) => InvHash::MsgWtx(WtxId {
                id: Hash::new(wtx_id.id.0),
                auth_digest: Hash::new(wtx_id.auth_digest.0),
            }),
            Some(UnminedTxId::Legacy(id)) => InvHash::Tx(Hash::new(id.0)),
            None => {
                let digest = sha2::Sha256::digest(sha2::Sha256::digest(&self.raw));
                InvHash::Tx(Hash::new(digest.into()))
            }
        }
    }
}

impl PartialEq for Tx {
    fn eq(&self, other: &Self) -> bool {
        self.raw == other.raw
    }
}

impl fmt::Debug for Tx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("Tx");
        s.field("len", &self.raw.len());
        match &self.parsed {
            Ok(tx) => s.field("version", &tx.version()),
            Err(e) => s.field("decode_error", e),
        };
        s.finish()
    }
}

impl Codec for Tx {
    fn encode<B: BufMut>(&self, buffer: &mut B) -> io::Result<()> {
        buffer.put_slice(&self.raw);
        Ok(())
    }

    /// Decodes one transaction from a stream, such as a block's transaction list.
    ///
    /// The transaction's length is only known after parsing, so a parse failure is an error.
    /// Use [`Tx::decode_payload`] for a `tx` message.
    fn decode<B: Buf>(bytes: &mut B) -> io::Result<Self> {
        let mut reader = RecordingReader {
            buf: bytes,
            raw: Vec::new(),
        };
        let tx = Transaction::zcash_deserialize(&mut reader)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        Ok(Self {
            raw: reader.raw,
            parsed: Ok(Arc::new(tx)),
        })
    }
}

// Reads from a `Buf` and keeps a copy of every byte read.
struct RecordingReader<'a, B> {
    buf: &'a mut B,
    raw: Vec<u8>,
}

impl<B: Buf> Read for RecordingReader<'_, B> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = out.len().min(self.buf.remaining());
        self.buf.copy_to_slice(&mut out[..n]);
        self.raw.extend_from_slice(&out[..n]);
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{protocol::payload::block::Block, vectors::BLOCK_MAINNET_3_562_040_BYTES};

    const IRONWOOD_TXID: &str = "97afb2f7c1b37afe4a530824b29c748d09605b7185b1158cdb895bcd18295ce0";

    #[test]
    fn mainnet_v6_block_round_trip() {
        let bytes = &BLOCK_MAINNET_3_562_040_BYTES[..];
        let block = Block::decode(&mut Cursor::new(bytes)).unwrap();
        assert_eq!(block.txs.len(), 5);

        let mut encoded = Vec::new();
        block.encode(&mut encoded).unwrap();
        assert_eq!(encoded, bytes);
    }

    #[test]
    fn mainnet_v6_ironwood_tx() {
        let block = Block::decode(&mut Cursor::new(&BLOCK_MAINNET_3_562_040_BYTES[..])).unwrap();
        let tx = block
            .txs
            .iter()
            .find(|tx| tx.transaction().unwrap().hash().to_string() == IRONWOOD_TXID)
            .unwrap();

        // A tx message with the same bytes parses the same way.
        let payload = Tx::decode_payload(&mut Cursor::new(tx.raw()));
        assert_eq!(&payload, tx);

        let parsed = payload.transaction().unwrap();
        assert_eq!(parsed.version(), 6);
        assert_eq!(payload.raw().len(), 18_668);
        assert_eq!(parsed.ironwood_actions().count(), 5);
        assert!(!parsed.has_transparent_inputs());
        let fee = parsed
            .value_balance(&std::collections::HashMap::<
                zebra_chain::transparent::OutPoint,
                zebra_chain::transparent::Utxo,
            >::new())
            .unwrap()
            .remaining_transaction_value()
            .unwrap();
        assert_eq!(i64::from(fee), 30_000);
        assert!(
            matches!(payload.inv_hash(), InvHash::MsgWtx(w) if w.id == Hash::new(parsed.hash().0))
        );
    }

    /// Two V7 transactions (ZIP 248, NU8) from zcash/zcash-test-vectors, `zip_0248_tx.py` at
    /// commit dcd4c78e, scenarios `transparent_1in_1out` and `transparent_2in_3out`: bytes,
    /// txid and authorizing data digest.
    const V7_VECTORS: [(&str, &str, &str); 2] = [
        (
            "0700008020a387879230e1428d61990502000010270000000000000500f0d8ffffffffffff01000040015b0ce152a8049e294c4d6e66b164939daffa2ef6ee6921481cdd86b3cc4318d9614fc820905d042b015d1a241851580000075251006a535352000001cfb1cd010000040100016a",
            "c8bc555c7f0ca2de9ba6a5b72537ad74e83902b6bb0fca53055a7bda8d5e90c6",
            "5393de2bc6c59738d69b5d7e3c1b52d0ca591818ebb3b4c33da920ea8e55a824",
        ),
        (
            "0700008020a387879230e1423e38d10a020000983a000000000000050068c5ffffffffffff0100008402421c69378af1e40f64e125946f62c2fa7b2fecbcb64b6968912a6381ce3dc166d56a1d62f5a8d755d59af80d06a745f44ab023752cb5b406ed8985e18130ab33362697b0e4e4c763ccb8f676495c222f033d24a723e7320000056a63535200c2e68955201900000863ac0063ac655253376b2542b82e000004ac636a000000acd20b180100001601000963635353006a00635101000752655165526352",
            "163e8b4d0335f7affa4400fc2fc28c25b8dffc8169b4f0de8b6c9943da5c7e18",
            "77da6041f967e6416376dad184107e1c5fb209c5e48003f4230f342475a6e490",
        ),
    ];

    #[test]
    fn v7_txs_parse_and_keep_their_ids() {
        for (raw, txid, auth_digest) in V7_VECTORS {
            let raw = hex::decode(raw).unwrap();
            let tx = Tx::decode_payload(&mut Cursor::new(&raw[..]));
            let parsed = tx.transaction().expect("a V7 transaction parses");
            assert_eq!(parsed.version(), 7);
            assert_eq!(tx.raw(), &raw[..]);
            assert_eq!(hex::encode(parsed.hash().0), txid);
            match tx.inv_hash() {
                InvHash::MsgWtx(wtx) => {
                    assert_eq!(wtx.id, Hash::new(parsed.hash().0));
                    assert_eq!(
                        wtx.auth_digest,
                        Hash::new(<[u8; 32]>::try_from(hex::decode(auth_digest).unwrap()).unwrap())
                    );
                }
                other => panic!("a V7 transaction has a wtxid, got {other:?}"),
            }
        }
    }

    #[test]
    fn undecodable_tx_payload_is_kept() {
        let raw = vec![6, 0, 0, 0x80, 1, 2, 3];
        let tx = Tx::decode_payload(&mut Cursor::new(&raw[..]));
        assert!(tx.transaction().is_none());
        assert!(tx.decode_error().is_some());
        assert_eq!(tx.raw(), &raw[..]);
        assert!(matches!(tx.inv_hash(), InvHash::Tx(_)));
    }

    #[test]
    fn testnet_legacy_txs_parse() {
        for block in Block::initial_testnet_blocks() {
            for tx in &block.txs {
                assert!(matches!(tx.inv_hash(), InvHash::Tx(_)));
            }
        }
    }
}
