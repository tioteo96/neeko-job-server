//! API tokens in PostgreSQL (`docs/SPEC.md` §9). Only hashes are stored.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use neeko_core::token::{ApiToken, Role, TokenHash};
use neeko_core::Error;
use uuid::Uuid;

use crate::{PgJobStore, Result, TokenStore};

struct TokenRow {
    id: Uuid,
    name: String,
    role: String,
    created_at: DateTime<Utc>,
    last_used_at: Option<DateTime<Utc>>,
    revoked_at: Option<DateTime<Utc>>,
}

impl TryFrom<TokenRow> for ApiToken {
    type Error = sqlx::Error;

    fn try_from(row: TokenRow) -> std::result::Result<Self, sqlx::Error> {
        Ok(Self {
            id: row.id,
            name: row.name,
            role: row
                .role
                .parse()
                .map_err(|e: String| sqlx::Error::Decode(e.into()))?,
            created_at: row.created_at,
            last_used_at: row.last_used_at,
            revoked_at: row.revoked_at,
        })
    }
}

#[async_trait]
impl TokenStore for PgJobStore {
    async fn create_token(&self, name: &str, role: Role, hash: &TokenHash) -> Result<ApiToken> {
        let row = sqlx::query_as!(
            TokenRow,
            "INSERT INTO api_tokens (id, name, role, token_hash, created_at)
             VALUES ($1, $2, $3, $4, $5)
             RETURNING id, name, role, created_at, last_used_at, revoked_at",
            Uuid::now_v7(),
            name,
            role.as_str(),
            hash.as_slice(),
            self.clock.now(),
        )
        .fetch_one(&self.pool)
        .await?;
        let token = ApiToken::try_from(row)?;
        tracing::info!(token_id = %token.id, name = %token.name, role = %token.role, "token created");
        Ok(token)
    }

    async fn list_tokens(&self) -> Result<Vec<ApiToken>> {
        let rows = sqlx::query_as!(
            TokenRow,
            "SELECT id, name, role, created_at, last_used_at, revoked_at
               FROM api_tokens ORDER BY id"
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(ApiToken::try_from)
            .collect::<std::result::Result<_, _>>()?)
    }

    async fn revoke_token(&self, id: Uuid) -> Result<ApiToken> {
        // Revoking twice keeps the first revocation time.
        let row = sqlx::query_as!(
            TokenRow,
            "UPDATE api_tokens SET revoked_at = coalesce(revoked_at, $2) WHERE id = $1
             RETURNING id, name, role, created_at, last_used_at, revoked_at",
            id,
            self.clock.now(),
        )
        .fetch_optional(&self.pool)
        .await?;
        let token = ApiToken::try_from(row.ok_or(Error::NotFound("token"))?)?;
        tracing::info!(token_id = %token.id, name = %token.name, "token revoked");
        Ok(token)
    }

    async fn authenticate(&self, hash: &TokenHash) -> Result<Option<(Uuid, Role)>> {
        let row = sqlx::query!(
            "UPDATE api_tokens SET last_used_at = $2
              WHERE token_hash = $1 AND revoked_at IS NULL
             RETURNING id, role",
            hash.as_slice(),
            self.clock.now(),
        )
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            let role = row
                .role
                .parse()
                .map_err(|e: String| sqlx::Error::Decode(e.into()))?;
            Ok((row.id, role))
        })
        .transpose()
    }
}
