pub mod cancel;
pub mod checkout;
pub mod list;
pub mod stream;

pub use cancel::*;
pub use checkout::*;
pub use list::*;
pub use stream::*;

use serde::{Deserialize, Serialize};
use sqlx::{FromRow, Postgres, Transaction};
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

#[derive(FromRow)]
struct OrderStockItemRow {
    product_id: i32,
    qty: i32,
}

pub fn is_terminal_order_status(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::Paid | OrderStatus::Failed | OrderStatus::Cancelled | OrderStatus::Expired
    )
}

pub async fn restore_order_stock(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
) -> Result<(), sqlx::Error> {
    let items = sqlx::query_as::<_, OrderStockItemRow>(
        r#"
            SELECT product_id, qty
            FROM order_items
            WHERE order_id = $1
            ORDER BY product_id ASC
        "#,
    )
    .bind(order_id)
    .fetch_all(&mut **tx)
    .await?;

    for item in items {
        sqlx::query(
            r#"
                UPDATE products
                SET stock = stock + $1, version = version + 1, updated_at = NOW()
                WHERE id = $2
            "#,
        )
        .bind(item.qty)
        .bind(item.product_id)
        .execute(&mut **tx)
        .await?;
    }

    Ok(())
}
