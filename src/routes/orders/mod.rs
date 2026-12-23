pub mod cancel;
pub mod checkout;
pub mod list;
pub mod stream;

pub use cancel::*;
pub use checkout::*;
pub use list::*;
pub use stream::*;

use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderStatus {
    CreatingPayment,
    WaitingPayment,
    Paid,
    Failed,
    Cancelled,
    Expired,
}

pub fn is_terminal_order_status(status: OrderStatus) -> bool {
    status.is_terminal()
}

impl OrderStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Paid | Self::Failed | Self::Cancelled | Self::Expired
        )
    }

    pub fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (
                Self::CreatingPayment,
                Self::WaitingPayment | Self::Paid | Self::Failed | Self::Expired
            ) | (
                Self::WaitingPayment,
                Self::Paid | Self::Failed | Self::Cancelled | Self::Expired
            )
        )
    }
}

pub async fn restore_order_stock(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
) -> Result<(), sqlx::Error> {
    // ORDER BY inside the UPDATE's subquery does not control lock order, so lock the
    // affected products in ascending id order first (same order checkout uses).
    sqlx::query_scalar!(
        r#"
            SELECT p.id
            FROM products p
            JOIN order_items oi ON oi.product_id = p.id
            WHERE oi.order_id = $1
            ORDER BY p.id ASC
            FOR UPDATE OF p
        "#,
        order_id,
    )
    .fetch_all(&mut **tx)
    .await?;

    sqlx::query!(
        r#"
            UPDATE products p
            SET stock = p.stock + oi.qty,
                version = p.version + 1,
                updated_at = NOW()
            FROM order_items oi
            WHERE oi.order_id = $1 AND p.id = oi.product_id
        "#,
        order_id,
    )
    .execute(&mut **tx)
    .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_state_machine_allows_valid_transitions() {
        use OrderStatus::*;

        assert!(CreatingPayment.can_transition_to(WaitingPayment));
        assert!(CreatingPayment.can_transition_to(Paid));
        assert!(CreatingPayment.can_transition_to(Failed));
        assert!(CreatingPayment.can_transition_to(Expired));

        assert!(WaitingPayment.can_transition_to(Paid));
        assert!(WaitingPayment.can_transition_to(Failed));
        assert!(WaitingPayment.can_transition_to(Cancelled));
        assert!(WaitingPayment.can_transition_to(Expired));
    }

    #[test]
    fn order_state_machine_rejects_invalid_and_terminal_transitions() {
        use OrderStatus::*;

        assert!(!CreatingPayment.can_transition_to(Cancelled));
        assert!(!CreatingPayment.can_transition_to(CreatingPayment));
        assert!(!WaitingPayment.can_transition_to(CreatingPayment));
        assert!(!WaitingPayment.can_transition_to(WaitingPayment));

        for terminal in [Paid, Failed, Cancelled, Expired] {
            assert!(terminal.is_terminal());
            for next in [
                CreatingPayment,
                WaitingPayment,
                Paid,
                Failed,
                Cancelled,
                Expired,
            ] {
                assert!(!terminal.can_transition_to(next));
            }
        }
    }
}
