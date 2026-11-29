use std::time::Duration;

use bigdecimal::{BigDecimal, ToPrimitive};
use derive_more::{AsRef, Deref, Display};
use diesel::prelude::*;
use serde_json::Value;

use crate::{
    CONFIG,
    api::EmptyResult,
    auth::{encode_jwt, generate_file_download_claims},
    config::PathType,
    db::{
        DbConn,
        schema::{attachments, ciphers},
    },
    error::MapResult,
};
use macros::IdFromParam;

use super::{CipherId, OrganizationId, UserId};

#[derive(Identifiable, Queryable, Insertable, AsChangeset)]
#[diesel(table_name = attachments)]
#[diesel(treat_none_as_null = true)]
#[diesel(primary_key(id))]
pub struct Attachment {
    pub id: AttachmentId,
    pub cipher_uuid: CipherId,
    pub file_name: String, // encrypted
    pub file_size: i64,
    pub akey: Option<String>,
}

/// Local methods
impl Attachment {
    pub const fn new(
        id: AttachmentId,
        cipher_uuid: CipherId,
        file_name: String,
        file_size: i64,
        akey: Option<String>,
    ) -> Self {
        Self {
            id,
            cipher_uuid,
            file_name,
            file_size,
            akey,
        }
    }

    pub fn get_file_path(&self) -> String {
        format!("{}/{}", self.cipher_uuid, self.id)
    }

    pub async fn get_url(&self, host: &str) -> Result<String, crate::Error> {
        let operator = CONFIG.opendal_operator_for_path_type(&PathType::Attachments)?;

        if crate::storage::is_fs_operator(&operator) {
            let token = encode_jwt(&generate_file_download_claims(self.cipher_uuid.clone(), self.id.clone()));
            Ok(format!("{host}/attachments/{}/{}?token={token}", self.cipher_uuid, self.id))
        } else {
            Ok(operator.presign_read(&self.get_file_path(), Duration::from_mins(1)).await?.uri().to_string())
        }
    }

    /// The attachment as sync and the cipher responses list it. Its `url` is a leftover from the old download flow.
    /// Clients get a signed URL from the attachment routes (`to_json_for_download`) instead, only the web vault and the
    /// CLI read this one, as a fallback when those routes answer 404.
    ///
    /// Ref: <https://github.com/bitwarden/server/blob/341acc9d3d8988cec8fe05debfa6d557cf5ab749/src/Api/Vault/Models/Response/AttachmentResponseModel.cs#L24-L29>
    pub fn to_json(&self, host: &str) -> Value {
        self.json_with_url(&format!("{host}/attachments/{}/{}", self.cipher_uuid, self.id))
    }

    /// The attachment with a `url` the client can download it from for a short while, for the attachment routes
    /// (`GET /ciphers/{id}/attachment/{attachmentId}`, its admin variant, the emergency access one).
    ///
    /// Ref: <https://github.com/bitwarden/server/blob/341acc9d3d8988cec8fe05debfa6d557cf5ab749/src/Api/Vault/Controllers/CiphersController.cs#L1699-L1717>
    pub async fn to_json_for_download(&self, host: &str) -> Result<Value, crate::Error> {
        Ok(self.json_with_url(&self.get_url(host).await?))
    }

    fn json_with_url(&self, url: &str) -> Value {
        json!({
            "id": self.id,
            "url": url,
            "fileName": self.file_name,
            "size": self.file_size.to_string(),
            "sizeName": crate::util::get_display_size(self.file_size),
            "key": self.akey,
            "object": "attachment"
        })
    }
}

/// Database methods
impl Attachment {
    pub async fn save(&self, conn: &DbConn) -> EmptyResult {
        db_run! { conn:
            mysql {
                diesel::insert_into(attachments::table)
                    .values(self)
                    .on_conflict(diesel::dsl::DuplicatedKeys)
                    .do_update()
                    .set(self)
                    .execute(conn)
                    .map_res("Error saving attachment")
            }
            postgresql, sqlite {
                diesel::insert_into(attachments::table)
                    .values(self)
                    .on_conflict(attachments::id)
                    .do_update()
                    .set(self)
                    .execute(conn)
                    .map_res("Error saving attachment")
            }
        }
    }

    pub async fn delete(&self, conn: &DbConn) -> EmptyResult {
        // Remove the database row first: when that fails the file is left untouched, so a stored
        // attachment never points at a file that is already gone.
        conn.run(move |conn| {
            crate::util::retry(
                || diesel::delete(attachments::table.filter(attachments::id.eq(&self.id))).execute(conn),
                10,
            )
            .map(|_| ())
            .map_res("Error deleting attachment")
        })
        .await?;

        // The row is gone, so the file no longer counts against quota nor shows up in listings. When its
        // deletion fails, record it for the cleanup job to retry instead of leaving an orphan behind.
        let file_path = self.get_file_path();
        let delete_result = match CONFIG.opendal_operator_for_path_type(&PathType::Attachments) {
            Ok(operator) => crate::storage::delete_file(&operator, &file_path).await.map_err(crate::Error::from),
            Err(e) => Err(e),
        };
        if let Err(e) = delete_result {
            warn!("Failed to delete attachment file '{file_path}': {e}; recorded for the cleanup job to retry");
            crate::storage::record_pending_delete(&file_path).await;
        }

        Ok(())
    }

    /// Retries deleting the attachment files whose earlier deletion failed, so they don't keep occupying
    /// storage. Runs from the scheduled attachment cleanup job.
    pub async fn purge_pending_deletes() {
        match CONFIG.opendal_operator_for_path_type(&PathType::Attachments) {
            Ok(operator) => crate::storage::retry_pending_deletes(&operator).await,
            Err(e) => error!("Failed to get the attachments operator for the cleanup job: {e}"),
        }
    }

    pub async fn delete_all_by_cipher(cipher_uuid: &CipherId, conn: &DbConn) -> EmptyResult {
        for attachment in Self::find_by_cipher(cipher_uuid, conn).await {
            attachment.delete(conn).await?;
        }
        Ok(())
    }

    pub async fn find_by_id(id: &AttachmentId, conn: &DbConn) -> Option<Self> {
        conn.run(move |conn| attachments::table.filter(attachments::id.eq(id.to_lowercase())).first::<Self>(conn).ok())
            .await
    }

    pub async fn find_by_cipher(cipher_uuid: &CipherId, conn: &DbConn) -> Vec<Self> {
        conn.run(move |conn| {
            attachments::table
                .filter(attachments::cipher_uuid.eq(cipher_uuid))
                .load::<Self>(conn)
                .expect("Error loading attachments")
        })
        .await
    }

    pub async fn size_by_user(user_uuid: &UserId, conn: &DbConn) -> i64 {
        conn.run(move |conn| {
            let result: Option<BigDecimal> = attachments::table
                .left_join(ciphers::table.on(ciphers::uuid.eq(attachments::cipher_uuid)))
                .filter(ciphers::user_uuid.eq(user_uuid))
                .select(diesel::dsl::sum(attachments::file_size))
                .first(conn)
                .expect("Error loading user attachment total size");

            match result.map(|r| r.to_i64()) {
                Some(Some(r)) => r,
                Some(None) => i64::MAX,
                None => 0,
            }
        })
        .await
    }

    pub async fn count_by_user(user_uuid: &UserId, conn: &DbConn) -> i64 {
        conn.run(move |conn| {
            attachments::table
                .left_join(ciphers::table.on(ciphers::uuid.eq(attachments::cipher_uuid)))
                .filter(ciphers::user_uuid.eq(user_uuid))
                .count()
                .first(conn)
                .unwrap_or(0)
        })
        .await
    }

    pub async fn size_by_org(org_uuid: &OrganizationId, conn: &DbConn) -> i64 {
        conn.run(move |conn| {
            let result: Option<BigDecimal> = attachments::table
                .left_join(ciphers::table.on(ciphers::uuid.eq(attachments::cipher_uuid)))
                .filter(ciphers::organization_uuid.eq(org_uuid))
                .select(diesel::dsl::sum(attachments::file_size))
                .first(conn)
                .expect("Error loading user attachment total size");

            match result.map(|r| r.to_i64()) {
                Some(Some(r)) => r,
                Some(None) => i64::MAX,
                None => 0,
            }
        })
        .await
    }

    pub async fn count_by_org(org_uuid: &OrganizationId, conn: &DbConn) -> i64 {
        conn.run(move |conn| {
            attachments::table
                .left_join(ciphers::table.on(ciphers::uuid.eq(attachments::cipher_uuid)))
                .filter(ciphers::organization_uuid.eq(org_uuid))
                .count()
                .first(conn)
                .unwrap_or(0)
        })
        .await
    }

    // This will return all attachments linked to the user or org
    // There is no filtering done here if the user actually has access!
    // It is used to speed up the sync process, and the matching is done in a different part.
    pub async fn find_all_by_user_and_orgs(
        user_uuid: &UserId,
        org_uuids: &Vec<OrganizationId>,
        conn: &DbConn,
    ) -> Vec<Self> {
        conn.run(move |conn| {
            attachments::table
                .left_join(ciphers::table.on(ciphers::uuid.eq(attachments::cipher_uuid)))
                .filter(ciphers::user_uuid.eq(user_uuid))
                .or_filter(ciphers::organization_uuid.eq_any(org_uuids))
                .select(attachments::all_columns)
                .load::<Self>(conn)
                .expect("Error loading attachments")
        })
        .await
    }
}

#[derive(
    Clone,
    Debug,
    AsRef,
    Deref,
    DieselNewType,
    Display,
    FromForm,
    Hash,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    IdFromParam,
)]
pub struct AttachmentId(pub String);

#[cfg(all(test, sqlite))]
mod tests {
    use super::*;
    use crate::{
        crypto,
        db::{
            models::{Cipher, User},
            test_db,
        },
        storage::test_flag,
    };
    use diesel::connection::SimpleConnection;
    use std::sync::atomic::Ordering;

    #[test]
    fn failed_file_delete_leaves_a_retryable_trace() {
        // Point the attachment storage and the pending-deletions ledger at a throwaway directory,
        // passed to the isolated test process before CONFIG initializes there. The closure reads the
        // folders back from CONFIG, because the child process gets its own copy of this dir.
        let dir = std::env::temp_dir().join(format!("vaultwarden-attachment-test-{}", crate::util::get_uuid()));
        let attachments_dir = dir.join("attachments");
        let env = [("DATA_FOLDER", dir.to_str().unwrap()), ("ATTACHMENTS_FOLDER", attachments_dir.to_str().unwrap())];

        test_db::run_with_env(&env, async |db| {
            let conn = db.conn();
            let mut user = User::new(&format!("{}@example.com", crate::util::get_uuid()), None);
            user.password_hash = b"existing-account".to_vec();
            user.save(&conn).await.unwrap();
            let mut cipher = Cipher::new(2);
            cipher.name = "Cipher".into();
            cipher.user_uuid = Some(user.uuid.clone());
            cipher.save(&conn).await.unwrap();

            let ledger_path = std::path::Path::new(&CONFIG.data_folder()).join("pending_attachment_deletions");
            let file_on_disk = |attachment: &Attachment| {
                std::path::Path::new(&CONFIG.attachments_folder()).join(attachment.get_file_path())
            };
            let store_attachment = async |cipher_uuid: &CipherId| {
                let attachment =
                    Attachment::new(crypto::generate_attachment_id(), cipher_uuid.clone(), "file".into(), 4, None);
                attachment.save(&conn).await.unwrap();
                std::fs::create_dir_all(file_on_disk(&attachment).parent().unwrap()).unwrap();
                std::fs::write(file_on_disk(&attachment), b"data").unwrap();
                attachment
            };

            // The storage layer fails once: the row goes, the file stays and the ledger records it.
            let attachment = store_attachment(&cipher.uuid).await;
            test_flag::FAIL_NEXT_DELETES.store(1, Ordering::Relaxed);
            attachment.delete(&conn).await.unwrap();
            assert!(Attachment::find_by_id(&attachment.id, &conn).await.is_none());
            assert_eq!(Attachment::size_by_user(&user.uuid, &conn).await, 0);
            assert!(file_on_disk(&attachment).exists());
            assert_eq!(std::fs::read_to_string(&ledger_path).unwrap().trim(), attachment.get_file_path());

            // The cleanup job retries the recorded file and empties the ledger.
            Attachment::purge_pending_deletes().await;
            assert!(!file_on_disk(&attachment).exists());
            assert!(!ledger_path.exists());

            // When the database row can't be deleted, the file is left alone and nothing is recorded.
            let attachment = store_attachment(&cipher.uuid).await;
            conn.run(|c| {
                c.batch_execute(
                    "CREATE TRIGGER reject_delete BEFORE DELETE ON attachments \
                     BEGIN SELECT RAISE(ABORT,'test failure'); END",
                )
            })
            .await
            .unwrap();
            let result = attachment.delete(&conn).await;
            conn.run(|c| c.batch_execute("DROP TRIGGER reject_delete")).await.unwrap();
            assert!(result.is_err());
            assert!(Attachment::find_by_id(&attachment.id, &conn).await.is_some());
            assert!(file_on_disk(&attachment).exists());
            assert!(!ledger_path.exists());
        });

        std::fs::remove_dir_all(&dir).ok();
    }
}
