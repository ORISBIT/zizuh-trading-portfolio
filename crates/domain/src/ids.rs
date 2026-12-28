use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Declares a transparent, UUID-backed strongly-typed identifier.
macro_rules! uuid_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub Uuid);

        impl $name {
            /// Generate a new time-ordered (v7) identifier.
            pub fn new() -> Self {
                Self(Uuid::now_v7())
            }

            pub fn from_uuid(id: Uuid) -> Self {
                Self(id)
            }

            pub fn as_uuid(&self) -> Uuid {
                self.0
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}", self.0)
            }
        }
    };
}

uuid_id!(
    /// A tenant (white-label customer company).
    TenantId
);
uuid_id!(
    /// A price quote.
    QuoteId
);
uuid_id!(
    /// A buy/sell order.
    OrderId
);
uuid_id!(
    /// A ledger account `(tenant, owner, asset)`.
    AccountId
);
uuid_id!(
    /// A single execution fill against an order.
    FillId
);
uuid_id!(
    /// A fund reservation against a ledger account.
    HoldId
);
