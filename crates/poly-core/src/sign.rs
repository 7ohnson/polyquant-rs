//! EIP-712 order signing for the Polymarket exchanges, plus the two REST auth schemes.
//!
//! Every byte layout here is pinned by `tests/vectors.json`, which was produced by the official Polymarket
//! client. See `tests/sdk_vectors.rs`.

use base64::{engine::general_purpose, Engine};
use hmac::{Hmac, Mac};
use k256::ecdsa::SigningKey;
use market::Action;
use sha3::{Digest, Keccak256};
use std::fmt;

pub type Address = [u8; 20];
pub type Hash = [u8; 32];

pub const CHAIN_ID: u64 = 137;

/// Exchange for CTF outcome tokens.
pub const EXCHANGE: &str = "0xE111180000d2663C0091e4f400237545B87B996B";
/// Exchange for CTF outcome tokens of multi-outcome ("negative risk") events.
pub const NEG_RISK_EXCHANGE: &str = "0xe2222d279d744050d28e00520010520000310F59";
/// Exchange for protocol-v2 position ids. The up/down markets trade here.
pub const EXCHANGE_V3: &str = "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa";

const ORDER_TYPE: &str = "Order(uint256 salt,address maker,address signer,uint256 tokenId,\
uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,\
bytes32 metadata,bytes32 builder)";

pub fn keccak(data: &[u8]) -> Hash {
    Keccak256::digest(data).into()
}

pub fn hex(data: &[u8]) -> String {
    use fmt::Write;
    data.iter()
        .fold(String::with_capacity(2 + data.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

pub fn hex0x(data: &[u8]) -> String {
    format!("0x{}", hex(data))
}

pub fn unhex<const N: usize>(s: &str) -> Option<[u8; N]> {
    let s = s.strip_prefix("0x").unwrap_or(s).as_bytes();
    if s.len() != N * 2 {
        return None;
    }
    let digit = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
    let mut out = [0; N];
    for (o, pair) in out.iter_mut().zip(s.chunks(2)) {
        *o = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(out)
}

/// EIP-55 mixed-case form. The exchange compares some header and body addresses as text.
pub fn checksum(a: &Address) -> String {
    let lower = hex(a);
    let h = hex(&keccak(lower.as_bytes()));
    let body: String = lower
        .chars()
        .zip(h.chars())
        .map(|(c, h)| if h >= '8' { c.to_ascii_uppercase() } else { c })
        .collect();
    format!("0x{body}")
}

/// Decimal uint256, the form in which Polymarket sends token ids.
pub fn parse_u256(s: &str) -> Option<Hash> {
    if s.is_empty() {
        return None;
    }
    let mut out = [0u8; 32];
    for c in s.chars() {
        let mut carry = c.to_digit(10)?;
        for b in out.iter_mut().rev() {
            let v = *b as u32 * 10 + carry;
            *b = v as u8;
            carry = v >> 8;
        }
        if carry != 0 {
            return None;
        }
    }
    Some(out)
}

/// Protocol-v2 position ids keep bits 40..104 zero. A CTF token id is a hash, so it never does.
pub fn is_v2_position(token: &Hash) -> bool {
    token[19..27].iter().all(|b| *b == 0)
}

fn word(n: u64) -> Hash {
    let mut w = [0; 32];
    w[24..].copy_from_slice(&n.to_be_bytes());
    w
}

fn address_word(a: &Address) -> Hash {
    let mut w = [0; 32];
    w[12..].copy_from_slice(a);
    w
}

fn hash_words(words: &[Hash]) -> Hash {
    keccak(&words.concat())
}

fn typed_digest(domain: &Hash, message: &Hash) -> Hash {
    keccak(&[&[0x19, 0x01][..], domain, message].concat())
}

/// How the account holds its funds. It decides who the order's signer is and how the signature is wrapped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalletType {
    /// The key's own address holds the funds.
    Eoa,
    /// Legacy smart wallet of accounts created with an email or Google login.
    Proxy,
    /// Legacy Gnosis Safe of accounts created with a browser wallet.
    Safe,
    /// Default smart wallet of accounts created since May 2026. Signatures are ERC-7739 wrapped.
    Deposit,
}

impl WalletType {
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s.to_ascii_lowercase().as_str() {
            "eoa" => Self::Eoa,
            "proxy" => Self::Proxy,
            "safe" => Self::Safe,
            "deposit" => Self::Deposit,
            _ => return None,
        })
    }
    pub fn signature_type(self) -> u8 {
        match self {
            Self::Eoa => 0,
            Self::Proxy => 1,
            Self::Safe => 2,
            Self::Deposit => 3,
        }
    }
}

/// The trading key. `Debug` shows the address only.
#[derive(Clone)]
pub struct Signer {
    key: SigningKey,
    address: Address,
}

impl fmt::Debug for Signer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Signer({})", checksum(&self.address))
    }
}

impl Signer {
    pub fn from_bytes(secret: &[u8; 32]) -> Option<Self> {
        let key = SigningKey::from_bytes(secret.into()).ok()?;
        let public = key.verifying_key().to_encoded_point(false);
        let mut address = [0; 20];
        address.copy_from_slice(&keccak(&public.as_bytes()[1..])[12..]);
        Some(Signer { key, address })
    }

    pub fn address(&self) -> Address {
        self.address
    }

    /// 65-byte `r || s || v` with v in {27, 28}.
    pub fn sign(&self, digest: &Hash) -> [u8; 65] {
        let (sig, recovery) = self
            .key
            .sign_prehash_recoverable(digest)
            .expect("a 32-byte digest is always signable");
        let mut out = [0; 65];
        out[..64].copy_from_slice(&sig.to_bytes());
        out[64] = 27 + recovery.to_byte();
        out
    }
}

/// One order as the exchange contract sees it. Amounts are in millionths of a dollar or share.
#[derive(Debug, Clone, PartialEq)]
pub struct Order {
    pub salt: u64,
    /// Address that holds the funds.
    pub maker: Address,
    /// Decimal token id.
    pub token_id: String,
    pub maker_amount: u64,
    pub taker_amount: u64,
    pub side: Action,
    pub wallet: WalletType,
    /// Creation time, Unix milliseconds.
    pub timestamp_ms: u64,
    pub neg_risk: bool,
}

/// What `sign_order` produces.
#[derive(Debug, Clone, PartialEq)]
pub struct SignedOrder {
    /// EIP-712 digest of the order. The exchange uses it as the order id, so it is known before sending.
    pub id: String,
    pub signature: String,
    /// Address in the order's `signer` field.
    pub signer: Address,
}

struct Exchange {
    address: Address,
    version: &'static str,
}

impl Order {
    fn exchange(&self, token: &Hash) -> Exchange {
        let (address, version) = if is_v2_position(token) {
            (EXCHANGE_V3, "3")
        } else if self.neg_risk {
            (NEG_RISK_EXCHANGE, "2")
        } else {
            (EXCHANGE, "2")
        };
        Exchange {
            address: unhex(address).expect("constant"),
            version,
        }
    }

    /// `None` if the token id is not a uint256.
    pub fn sign(&self, signer: &Signer) -> Option<SignedOrder> {
        let token = parse_u256(&self.token_id)?;
        let ex = self.exchange(&token);
        let domain = hash_words(&[
            keccak(b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"),
            keccak(b"Polymarket CTF Exchange"),
            keccak(ex.version.as_bytes()),
            word(CHAIN_ID),
            address_word(&ex.address),
        ]);
        // A deposit wallet signs as itself: the contract checks the owner's signature through ERC-1271.
        let order_signer = match self.wallet {
            WalletType::Deposit => self.maker,
            _ => signer.address(),
        };
        let contents = hash_words(&[
            keccak(ORDER_TYPE.as_bytes()),
            word(self.salt),
            address_word(&self.maker),
            address_word(&order_signer),
            token,
            word(self.maker_amount),
            word(self.taker_amount),
            word(match self.side {
                Action::Buy => 0,
                Action::Sell => 1,
            }),
            word(self.wallet.signature_type() as u64),
            word(self.timestamp_ms),
            [0; 32], // metadata
            [0; 32], // builder
        ]);
        let digest = typed_digest(&domain, &contents);
        let signature = if self.wallet == WalletType::Deposit {
            // ERC-7739: the owner signs the order nested inside the wallet's own domain. The contract needs
            // the outer domain, the order hash and the type string to rebuild that digest.
            let nested = hash_words(&[
                keccak(
                    format!(
                        "TypedDataSign(Order contents,string name,string version,uint256 chainId,\
address verifyingContract,bytes32 salt){ORDER_TYPE}"
                    )
                    .as_bytes(),
                ),
                contents,
                keccak(b"DepositWallet"),
                keccak(b"1"),
                word(CHAIN_ID),
                address_word(&self.maker),
                [0; 32],
            ]);
            let mut sig = signer.sign(&typed_digest(&domain, &nested)).to_vec();
            sig.extend(domain);
            sig.extend(contents);
            sig.extend(ORDER_TYPE.as_bytes());
            sig.extend((ORDER_TYPE.len() as u16).to_be_bytes());
            sig
        } else {
            signer.sign(&digest).to_vec()
        };
        Some(SignedOrder {
            id: hex0x(&digest),
            signature: hex0x(&signature),
            signer: order_signer,
        })
    }
}

/// Address of the exchange contract that settles this token. It must hold the spending approval.
pub fn exchange_for(token_id: &str, neg_risk: bool) -> Option<&'static str> {
    Some(match parse_u256(token_id)? {
        t if is_v2_position(&t) => EXCHANGE_V3,
        _ if neg_risk => NEG_RISK_EXCHANGE,
        _ => EXCHANGE,
    })
}

/// L1 auth: prove ownership of the key to create or fetch API credentials.
pub fn l1_signature(signer: &Signer, timestamp: i64, nonce: u64) -> String {
    let domain = hash_words(&[
        keccak(b"EIP712Domain(string name,string version,uint256 chainId)"),
        keccak(b"ClobAuthDomain"),
        keccak(b"1"),
        word(CHAIN_ID),
    ]);
    let message = hash_words(&[
        keccak(b"ClobAuth(address address,string timestamp,uint256 nonce,string message)"),
        address_word(&signer.address()),
        keccak(timestamp.to_string().as_bytes()),
        word(nonce),
        keccak(b"This message attests that I control the given wallet"),
    ]);
    hex0x(&signer.sign(&typed_digest(&domain, &message)))
}

/// L2 auth: HMAC over `timestamp + method + path + body`. The path never contains the query string.
/// `None` if the API secret is not base64.
pub fn l2_signature(
    secret: &str,
    timestamp: i64,
    method: &str,
    path: &str,
    body: &str,
) -> Option<String> {
    let key = general_purpose::URL_SAFE_NO_PAD
        .decode(
            secret
                .trim_end_matches('=')
                .replace('+', "-")
                .replace('/', "_"),
        )
        .ok()?;
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(&key).ok()?;
    mac.update(format!("{timestamp}{method}{path}{body}").as_bytes());
    Some(general_purpose::URL_SAFE.encode(mac.finalize().into_bytes()))
}
