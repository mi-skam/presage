use std::time::Duration;

use libsignal_service::{configuration::Endpoint, push_service::HttpAuthOverride};
use reqwest::{Method, Response, StatusCode};
use serde::Deserialize;

use super::{Manager, Registered};
use crate::store::Store;

/// The primary's decision during link-and-sync. The response body is encrypted.
pub enum TransferArchive {
    Uploaded(Response),
    Retry,
    RelinkRequested,
    ContinueWithoutUpload,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TransferResponse {
    Uploaded { cdn: u32, key: String },
    Error { error: TransferError },
}

#[derive(Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum TransferError {
    RelinkRequested,
    ContinueWithoutUpload,
}

impl<S: Store> Manager<S, Registered> {
    /// `None` means the phone hasn't finished uploading. Poll only during linking.
    pub async fn transfer_archive(
        &self,
        timeout: Duration,
    ) -> Result<Option<TransferArchive>, crate::Error<S::Error>> {
        let invalid = || libsignal_service::prelude::ServiceError::InvalidFrame {
            reason: "invalid link-and-sync response",
        };
        let response = self
            .identified_push_service()
            .request(
                Method::GET,
                Endpoint::service(format!(
                    "/v1/devices/transfer_archive?timeout={}",
                    timeout.as_secs().clamp(1, 50)
                )),
                HttpAuthOverride::NoOverride,
            )?
            .send()
            .await;
        let Ok(response) = response else {
            return Ok(Some(TransferArchive::Retry));
        };
        match response.status() {
            StatusCode::NO_CONTENT => return Ok(None),
            StatusCode::OK => (),
            status if status.is_server_error() => return Ok(Some(TransferArchive::Retry)),
            _ => return Err(invalid().into()),
        }
        let mut response = response;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| invalid())? {
            if body.len() + chunk.len() > 4096 {
                return Err(invalid().into());
            }
            body.extend_from_slice(&chunk);
        }
        let archive = match serde_json::from_slice(&body).map_err(|_| invalid())? {
            TransferResponse::Uploaded { cdn, key } => {
                if key.is_empty()
                    || !key
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                {
                    return Err(invalid().into());
                }
                let download = self
                    .unidentified_push_service()
                    .request(
                        Method::GET,
                        Endpoint::cdn(cdn, format!("attachments/{key}")),
                        HttpAuthOverride::Unidentified,
                    )?
                    .send()
                    .await;
                let Ok(download) = download else {
                    return Ok(Some(TransferArchive::Retry));
                };
                if download.status().is_server_error() {
                    return Ok(Some(TransferArchive::Retry));
                }
                if download.status() != StatusCode::OK {
                    return Err(invalid().into());
                }
                TransferArchive::Uploaded(download)
            }
            TransferResponse::Error {
                error: TransferError::RelinkRequested,
            } => TransferArchive::RelinkRequested,
            TransferResponse::Error {
                error: TransferError::ContinueWithoutUpload,
            } => TransferArchive::ContinueWithoutUpload,
        };
        Ok(Some(archive))
    }
}
