//! EVM (Ethereum + L2) JSON-RPC delivery backend.
//!
//! Encodes an ERC-20 `transfer(address,uint256)`, scales the stablecoin amount
//! into integer base units, broadcasts a signed raw transaction via
//! `eth_sendRawTransaction`, and derives confirmation depth from
//! `eth_getTransactionReceipt` + `eth_blockNumber`.
//!
//! Signing is delegated to an injected [`RawTxSigner`]. The production binary
//! wires **no** signer (see the crate-level safety note), so [`broadcast`] there
//! fails closed with [`DeliveryError::SignerUnavailable`] rather than ever
//! touching customer funds.
//!
//! [`broadcast`]: EvmRpcDelivery::broadcast

use bigdecimal::BigDecimal;
use bigdecimal::num_bigint::{BigInt, Sign};

use crate::{
    Broadcast, Confirmation, ConfirmationStatus, DeliveryError, DeliveryRequest, OnchainDelivery,
    is_evm, validate,
};

/// ERC-20 `transfer(address,uint256)` 4-byte selector = `keccak256(sig)[0..4]`.
const ERC20_TRANSFER_SELECTOR: &str = "a9059cbb";

/// Signs a delivery into a raw, broadcastable transaction (`0x`-hex).
///
/// Kept abstract so the production binary can ship with no implementation wired
/// in (live broadcast disabled) while tests inject a fake. A real implementation
/// would build the EIP-1559 tx (to = token contract, data = `calldata`, nonce,
/// gas, chain id) and sign it with the custodied key.
pub trait RawTxSigner: Send + Sync {
    fn sign_transfer(&self, req: &DeliveryRequest, calldata: &str)
    -> Result<String, DeliveryError>;
}

/// A real EVM JSON-RPC delivery client.
pub struct EvmRpcDelivery {
    http: reqwest::Client,
    rpc_url: String,
    signer: Option<Box<dyn RawTxSigner>>,
}

impl EvmRpcDelivery {
    /// Build a client against `rpc_url`. No signer is attached, so [`broadcast`]
    /// fails closed until [`with_signer`] is called — the production default.
    ///
    /// [`broadcast`]: EvmRpcDelivery::broadcast
    /// [`with_signer`]: EvmRpcDelivery::with_signer
    pub fn new(rpc_url: impl Into<String>) -> Result<Self, DeliveryError> {
        let rpc_url = rpc_url.into();
        // The public example only accepts the literal loopback origin of a test server.
        let origin = rpc_url.trim_end_matches('/');
        let port = origin
            .strip_prefix("http://127.0.0.1:")
            .and_then(|s| s.parse::<u16>().ok())
            .filter(|p| *p != 0);
        if port.is_none() {
            return Err(DeliveryError::InvalidRequest(
                "this adapter only accepts local test servers".into(),
            ));
        }
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| DeliveryError::Transport(e.to_string()))?;
        Ok(Self {
            http,
            rpc_url,
            signer: None,
        })
    }

    /// Attach a signer, enabling live broadcast. Provisioning a signer is a
    /// deliberate, custody-reviewed action — never the default.
    pub fn with_signer(mut self, signer: Box<dyn RawTxSigner>) -> Self {
        self.signer = Some(signer);
        self
    }

    /// One JSON-RPC round-trip, returning the `result` value.
    async fn rpc(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, DeliveryError> {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });
        let resp = self
            .http
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| DeliveryError::Transport(e.to_string()))?;
        let status = resp.status();
        let val: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| DeliveryError::MalformedResponse(e.to_string()))?;
        if let Some(err) = val.get("error") {
            return Err(DeliveryError::Rpc(err.to_string()));
        }
        if !status.is_success() {
            return Err(DeliveryError::Rpc(format!("http {status}")));
        }
        val.get("result")
            .cloned()
            .ok_or_else(|| DeliveryError::MalformedResponse("missing 'result' field".into()))
    }
}

impl OnchainDelivery for EvmRpcDelivery {
    async fn broadcast(&self, req: &DeliveryRequest) -> Result<Broadcast, DeliveryError> {
        validate(req)?;
        if !is_evm(&req.target) {
            return Err(DeliveryError::InvalidRequest(format!(
                "EVM backend cannot deliver on {:?}",
                req.target.chain
            )));
        }
        let calldata =
            encode_erc20_transfer(req.target.address.as_str(), &req.amount, req.token_decimals)?;
        // Fail closed if no key is provisioned — this is the safety hinge.
        let signer = self
            .signer
            .as_ref()
            .ok_or(DeliveryError::SignerUnavailable)?;
        let raw_tx = signer.sign_transfer(req, &calldata)?;
        let result = self
            .rpc("eth_sendRawTransaction", serde_json::json!([raw_tx]))
            .await?;
        let tx_hash = result
            .as_str()
            .ok_or_else(|| DeliveryError::MalformedResponse("tx hash was not a string".into()))?
            .to_string();
        Ok(Broadcast { tx_hash })
    }

    async fn confirmation(&self, tx_hash: &str) -> Result<Confirmation, DeliveryError> {
        let receipt = self
            .rpc("eth_getTransactionReceipt", serde_json::json!([tx_hash]))
            .await?;
        // No receipt yet → not mined.
        if receipt.is_null() {
            return Ok(Confirmation {
                status: ConfirmationStatus::Pending,
                confirmations: 0,
            });
        }
        // Reverted on-chain → terminal failure.
        if receipt.get("status").and_then(|v| v.as_str()) == Some("0x0") {
            return Ok(Confirmation {
                status: ConfirmationStatus::Failed,
                confirmations: 0,
            });
        }
        let block_hex = receipt
            .get("blockNumber")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                DeliveryError::MalformedResponse("receipt missing blockNumber".into())
            })?;
        let block = parse_hex_u64(block_hex)?;

        let head_hex = self.rpc("eth_blockNumber", serde_json::json!([])).await?;
        let head = head_hex
            .as_str()
            .ok_or_else(|| DeliveryError::MalformedResponse("blockNumber not a string".into()))?;
        let head = parse_hex_u64(head)?;

        // Inclusion block counts as confirmation #1.
        let confirmations = head.saturating_sub(block) + 1;
        Ok(Confirmation {
            status: ConfirmationStatus::Mined,
            confirmations,
        })
    }
}

/// ABI-encode `transfer(address,uint256)` calldata as a `0x`-hex string:
/// 4-byte selector + 32-byte left-padded recipient + 32-byte big-endian amount.
///
/// `amount` is scaled by `10^decimals` and must land on an exact non-negative
/// integer that fits in `uint256`; anything finer (sub-base-unit dust) or larger
/// is an [`DeliveryError::InvalidRequest`] rather than a silent round.
pub fn encode_erc20_transfer(
    to_address: &str,
    amount: &domain::Money,
    decimals: u8,
) -> Result<String, DeliveryError> {
    let addr = encode_address_arg(to_address)?;
    let amt = encode_uint256_base_units(amount, decimals)?;
    Ok(format!("0x{ERC20_TRANSFER_SELECTOR}{addr}{amt}"))
}

/// Left-pad a 20-byte `0x` EVM address to a 32-byte ABI word (lowercased).
fn encode_address_arg(addr: &str) -> Result<String, DeliveryError> {
    let body = addr.strip_prefix("0x").unwrap_or(addr);
    if body.len() != 40 || !body.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(DeliveryError::InvalidRequest(format!(
            "invalid EVM address: {addr}"
        )));
    }
    Ok(format!("{:0>64}", body.to_ascii_lowercase()))
}

/// Scale `amount` by `10^decimals` into an exact integer and ABI-encode it as a
/// 32-byte big-endian `uint256` hex word.
fn encode_uint256_base_units(
    amount: &domain::Money,
    decimals: u8,
) -> Result<String, DeliveryError> {
    let scaled = amount.value().clone() * pow10_decimal(decimals);
    // `normalized` strips trailing zeros so a whole value lands on exponent <= 0.
    let (mantissa, exponent) = scaled.normalized().into_bigint_and_exponent();
    if exponent > 0 {
        return Err(DeliveryError::InvalidRequest(format!(
            "amount {amount} has finer precision than {decimals} token decimals allow"
        )));
    }
    // exponent <= 0: the true integer is mantissa * 10^(-exponent).
    let mut base_units = mantissa;
    if exponent < 0 {
        base_units *= pow10_bigint((-exponent) as u32);
    }

    let (sign, bytes) = base_units.to_bytes_be();
    if sign == Sign::Minus {
        return Err(DeliveryError::InvalidRequest(
            "amount must be positive".into(),
        ));
    }
    if bytes.len() > 32 {
        return Err(DeliveryError::InvalidRequest(
            "amount exceeds uint256".into(),
        ));
    }
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    Ok(format!("{hex:0>64}"))
}

fn pow10_bigint(exp: u32) -> BigInt {
    let mut v = BigInt::from(1);
    for _ in 0..exp {
        v *= 10;
    }
    v
}

fn pow10_decimal(decimals: u8) -> BigDecimal {
    BigDecimal::from(pow10_bigint(decimals as u32))
}

/// Parse a `0x`-prefixed hex quantity (as EVM JSON-RPC returns) into `u64`.
fn parse_hex_u64(s: &str) -> Result<u64, DeliveryError> {
    let body = s.strip_prefix("0x").unwrap_or(s);
    u64::from_str_radix(body, 16)
        .map_err(|e| DeliveryError::MalformedResponse(format!("bad hex quantity '{s}': {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::Money;
    use domain::ids::OrderId;
    use domain::onramp::{Chain, DeliveryTarget, Stablecoin};
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const RECIPIENT: &str = "0x52908400098527886E0F7030069857D2E4169EE7";

    fn req(amount: &str) -> DeliveryRequest {
        DeliveryRequest {
            order_id: OrderId::new(),
            target: DeliveryTarget::new(Chain::Polygon, Stablecoin::Usdc, RECIPIENT)
                .expect("valid evm address"),
            amount: Money::parse(amount).expect("valid money"),
            token_address: format!("0x{:040x}", 42_u64),
            token_decimals: 6,
        }
    }

    /// A fake signer that returns a fixed raw tx, so the broadcast path can be
    /// exercised in tests without any real key.
    struct FixedSigner(&'static str);
    impl RawTxSigner for FixedSigner {
        fn sign_transfer(
            &self,
            _req: &DeliveryRequest,
            _calldata: &str,
        ) -> Result<String, DeliveryError> {
            Ok(self.0.to_string())
        }
    }

    // ---- calldata encoding (pure) -------------------------------------------

    #[test]
    fn encodes_one_usdc_transfer() {
        // 1 USDC at 6 decimals = 1_000_000 = 0xF4240.
        let data = encode_erc20_transfer(RECIPIENT, &Money::parse("1").unwrap(), 6).unwrap();
        let expected = format!(
            "0x{ERC20_TRANSFER_SELECTOR}\
             00000000000000000000000052908400098527886e0f7030069857d2e4169ee7\
             00000000000000000000000000000000000000000000000000000000000f4240"
        );
        assert_eq!(data, expected);
    }

    #[test]
    fn encodes_smallest_base_unit() {
        // 0.000001 USDC = exactly 1 base unit.
        let data = encode_erc20_transfer(RECIPIENT, &Money::parse("0.000001").unwrap(), 6).unwrap();
        assert!(data.ends_with(&format!("{:0>64}", "1")));
    }

    #[test]
    fn rejects_subunit_precision() {
        // 0.0000001 USDC is finer than 6 decimals → reject, never round.
        let err = encode_erc20_transfer(RECIPIENT, &Money::parse("0.0000001").unwrap(), 6)
            .expect_err("too-fine amount must be rejected");
        assert!(matches!(err, DeliveryError::InvalidRequest(_)));
    }

    #[test]
    fn rejects_bad_address() {
        let err = encode_erc20_transfer("0xnothex", &Money::parse("1").unwrap(), 6)
            .expect_err("bad address must be rejected");
        assert!(matches!(err, DeliveryError::InvalidRequest(_)));
    }

    #[test]
    fn parses_hex_quantities() {
        assert_eq!(parse_hex_u64("0x10").unwrap(), 16);
        assert_eq!(parse_hex_u64("0x0").unwrap(), 0);
        assert!(parse_hex_u64("0xzz").is_err());
    }

    // ---- broadcast / confirmation (over a mock RPC) -------------------------

    #[tokio::test]
    async fn broadcast_without_signer_fails_closed() {
        let evm = EvmRpcDelivery::new("http://127.0.0.1:1").unwrap();
        let err = evm
            .broadcast(&req("100"))
            .await
            .expect_err("no signer → must refuse to broadcast");
        assert!(matches!(err, DeliveryError::SignerUnavailable));
    }

    #[tokio::test]
    async fn broadcast_with_signer_returns_tx_hash() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/"))
            .and(body_string_contains("eth_sendRawTransaction"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": "0xdeadbeefcafe",
            })))
            .mount(&server)
            .await;

        let evm = EvmRpcDelivery::new(format!("{}/", server.uri()))
            .unwrap()
            .with_signer(Box::new(FixedSigner("0xsignedraw")));
        let b = evm.broadcast(&req("100")).await.expect("broadcast");
        assert_eq!(b.tx_hash, "0xdeadbeefcafe");
    }

    #[tokio::test]
    async fn confirmation_counts_depth_from_head() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_string_contains("eth_getTransactionReceipt"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0", "id": 1,
                "result": { "status": "0x1", "blockNumber": "0x10" },
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(body_string_contains("eth_blockNumber"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "result": "0x14",
            })))
            .mount(&server)
            .await;

        let evm = EvmRpcDelivery::new(format!("{}/", server.uri())).unwrap();
        let c = evm.confirmation("0xabc").await.expect("confirmation");
        assert_eq!(c.status, ConfirmationStatus::Mined);
        // 0x14 - 0x10 + 1 = 5
        assert_eq!(c.confirmations, 5);
    }

    #[tokio::test]
    async fn confirmation_pending_when_no_receipt() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_string_contains("eth_getTransactionReceipt"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "result": serde_json::Value::Null,
            })))
            .mount(&server)
            .await;

        let evm = EvmRpcDelivery::new(format!("{}/", server.uri())).unwrap();
        let c = evm.confirmation("0xabc").await.expect("confirmation");
        assert_eq!(c.status, ConfirmationStatus::Pending);
        assert_eq!(c.confirmations, 0);
    }

    #[tokio::test]
    async fn confirmation_failed_on_revert() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_string_contains("eth_getTransactionReceipt"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0", "id": 1,
                "result": { "status": "0x0", "blockNumber": "0x10" },
            })))
            .mount(&server)
            .await;

        let evm = EvmRpcDelivery::new(format!("{}/", server.uri())).unwrap();
        let c = evm.confirmation("0xabc").await.expect("confirmation");
        assert_eq!(c.status, ConfirmationStatus::Failed);
    }

    #[tokio::test]
    async fn rpc_error_object_is_surfaced() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0", "id": 1,
                "error": { "code": -32000, "message": "nonce too low" },
            })))
            .mount(&server)
            .await;

        let evm = EvmRpcDelivery::new(format!("{}/", server.uri())).unwrap();
        let err = evm.confirmation("0xabc").await.expect_err("rpc error");
        assert!(matches!(err, DeliveryError::Rpc(_)));
    }
}

#[cfg(test)]
mod portfolio_tests {
    use super::EvmRpcDelivery;
    #[test]
    fn rejects_remote_transport() {
        assert!(EvmRpcDelivery::new("https://example.invalid").is_err());
    }
}
