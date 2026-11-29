use std::sync::LazyLock;

/// Serializes reads and writes of the pending-deletions ledger between request handlers and the cleanup job.
static PENDING_DELETES_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Name, inside the data folder, of the ledger listing attachment files whose deletion from storage failed
/// after their database row was already removed. The attachment cleanup job retries them, so they don't
/// linger in storage forever.
const PENDING_DELETES_LEDGER: &str = "pending_attachment_deletions";

fn pending_deletes_operator() -> Result<opendal::Operator, crate::Error> {
    crate::CONFIG.opendal_operator_for_path_type(&crate::config::PathType::Data)
}

async fn read_pending_deletes(operator: &opendal::Operator) -> Result<Vec<String>, crate::Error> {
    match operator.read(PENDING_DELETES_LEDGER).await {
        Ok(contents) => Ok(String::from_utf8_lossy(&contents.to_bytes())
            .lines()
            .filter(|line| !line.is_empty())
            .map(str::to_owned)
            .collect()),
        Err(e) if e.kind() == opendal::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e.into()),
    }
}

async fn write_pending_deletes(operator: &opendal::Operator, pending: &[String]) -> Result<(), crate::Error> {
    if pending.is_empty() {
        delete_file(operator, PENDING_DELETES_LEDGER).await?;
    } else {
        operator.write(PENDING_DELETES_LEDGER, format!("{}\n", pending.join("\n"))).await?;
    }
    Ok(())
}

/// Deletes a single file through the operator, treating an already missing file as deleted.
pub(crate) async fn delete_file(operator: &opendal::Operator, path: &str) -> Result<(), opendal::Error> {
    #[cfg(all(test, sqlite))]
    if test_flag::FAIL_NEXT_DELETES
        .try_update(std::sync::atomic::Ordering::Relaxed, std::sync::atomic::Ordering::Relaxed, |remaining| {
            remaining.checked_sub(1)
        })
        .is_ok()
    {
        return Err(opendal::Error::new(opendal::ErrorKind::Unexpected, "storage delete failure injected by test"));
    }

    match operator.delete(path).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == opendal::ErrorKind::NotFound => {
            debug!("File '{path}' already deleted.");
            Ok(())
        }
        Err(e) => Err(e),
    }
}

/// Records an attachment file that could not be deleted, so the cleanup job retries it later instead of
/// the file leaking, unaccounted for, in storage.
pub(crate) async fn record_pending_delete(file_path: &str) {
    let _guard = PENDING_DELETES_LOCK.lock().await;
    let result = async {
        let operator = pending_deletes_operator()?;
        let mut pending = read_pending_deletes(&operator).await?;
        pending.push(file_path.to_owned());
        write_pending_deletes(&operator, &pending).await
    }
    .await;
    if let Err(e) = result {
        error!("Failed to record '{file_path}' in the pending deletions ledger: {e}");
    }
}

/// Retries deleting the files recorded by [`record_pending_delete`], dropping from the ledger the ones
/// that are gone and keeping the ones that still fail for the next run.
pub(crate) async fn retry_pending_deletes(operator: &opendal::Operator) {
    let _guard = PENDING_DELETES_LOCK.lock().await;
    let result = async {
        let ledger = pending_deletes_operator()?;
        let pending = read_pending_deletes(&ledger).await?;
        let mut remaining = Vec::new();
        for file_path in pending {
            match delete_file(operator, &file_path).await {
                Ok(()) => info!("Deleted lingering attachment file '{file_path}'"),
                Err(e) => {
                    warn!("Failed to delete lingering attachment file '{file_path}': {e}");
                    remaining.push(file_path);
                }
            }
        }
        write_pending_deletes(&ledger, &remaining).await
    }
    .await;
    if let Err(e) = result {
        error!("Failed to retry the pending attachment deletions: {e}");
    }
}

#[cfg(all(test, sqlite))]
pub(crate) mod test_flag {
    /// Number of `delete_file` calls that should fail before storage deletes succeed again, for tests.
    pub(crate) static FAIL_NEXT_DELETES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
}

pub(crate) fn join_path(base: &str, child: &str) -> String {
    #[cfg(s3)]
    if s3::is_uri(base) {
        return s3::join_path(base, child);
    }

    let base = base.trim_end_matches('/');
    let child = child.trim_start_matches('/');
    if base.is_empty() {
        child.to_owned()
    } else if child.is_empty() {
        base.to_owned()
    } else {
        format!("{base}/{child}")
    }
}

pub(crate) fn with_extension(path: &str, extension: &str) -> String {
    let extension = extension.trim_start_matches('.');

    #[cfg(s3)]
    if s3::is_uri(path) {
        return s3::with_extension(path, extension);
    }

    format!("{path}.{extension}")
}

pub(crate) fn parent(path: &str) -> Option<String> {
    #[cfg(s3)]
    if s3::is_uri(path) {
        return s3::parent(path);
    }

    std::path::Path::new(path).parent()?.to_str().map(str::to_owned)
}

pub(crate) fn file_name(path: &str) -> Option<String> {
    #[cfg(s3)]
    if s3::is_uri(path) {
        return s3::file_name(path);
    }

    std::path::Path::new(path).file_name()?.to_str().map(str::to_owned)
}

pub(crate) fn is_fs_operator(operator: &opendal::Operator) -> bool {
    operator.info().scheme() == opendal::services::FS_SCHEME
}

pub(crate) fn operator_for_path(path: &str) -> Result<opendal::Operator, crate::Error> {
    // Cache of previously built operators by path
    static OPERATORS_BY_PATH: LazyLock<dashmap::DashMap<String, opendal::Operator>> =
        LazyLock::new(dashmap::DashMap::new);

    if let Some(operator) = OPERATORS_BY_PATH.get(path) {
        return Ok(operator.clone());
    }

    let operator = if path.starts_with("s3://") {
        #[cfg(not(s3))]
        return Err(opendal::Error::new(opendal::ErrorKind::ConfigInvalid, "S3 support is not enabled").into());

        #[cfg(s3)]
        s3::operator_for_path(path)?
    } else {
        let builder = opendal::services::Fs::default().root(path);
        opendal::Operator::new(builder)?
    };

    OPERATORS_BY_PATH.insert(path.to_owned(), operator.clone());

    Ok(operator)
}

#[cfg(s3)]
mod s3 {
    use std::sync::LazyLock;

    use opendal_http_transport_reqwest::ReqwestTransport;
    use reqwest::Url;

    use crate::error::Error;

    static HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
        // Storage endpoints are administrator-configured and may be private.
        crate::http_client::get_reqwest_client_builder(false).build().expect("Failed to build OpenDAL HTTP client")
    });

    pub(super) fn is_uri(path: &str) -> bool {
        path.starts_with("s3://")
    }

    pub(super) fn join_path(base: &str, child: &str) -> String {
        if let Ok(mut url) = Url::parse(base) {
            let mut segments = path_segments(&url);
            segments.extend(child.split('/').filter(|segment| !segment.is_empty()).map(str::to_owned));
            set_path_segments(&mut url, &segments);
            return url.to_string();
        }

        let base = base.trim_end_matches('/');
        let child = child.trim_start_matches('/');
        if base.is_empty() {
            child.to_owned()
        } else if child.is_empty() {
            base.to_owned()
        } else {
            format!("{base}/{child}")
        }
    }

    pub(super) fn with_extension(path: &str, extension: &str) -> String {
        if let Ok(mut url) = Url::parse(path) {
            let mut segments = path_segments(&url);
            if let Some(file_name) = segments.last_mut() {
                file_name.push('.');
                file_name.push_str(extension);
                set_path_segments(&mut url, &segments);
                return url.to_string();
            }
        }

        format!("{path}.{extension}")
    }

    pub(super) fn parent(path: &str) -> Option<String> {
        if let Ok(mut url) = Url::parse(path) {
            let mut segments = path_segments(&url);
            segments.pop()?;
            set_path_segments(&mut url, &segments);
            return Some(url.to_string());
        }

        std::path::Path::new(path).parent()?.to_str().map(str::to_owned)
    }

    pub(super) fn file_name(path: &str) -> Option<String> {
        if let Ok(url) = Url::parse(path) {
            return path_segments(&url).pop();
        }

        std::path::Path::new(path).file_name()?.to_str().map(str::to_owned)
    }

    fn path_segments(url: &Url) -> Vec<String> {
        url.path_segments()
            .map_or_default(|segments| segments.filter(|segment| !segment.is_empty()).map(str::to_owned).collect())
    }

    fn set_path_segments(url: &mut Url, segments: &[String]) {
        if segments.is_empty() {
            url.set_path("");
        } else {
            url.set_path(&format!("/{}", segments.join("/")));
        }
    }

    pub(super) fn operator_for_path(path: &str) -> Result<opendal::Operator, Error> {
        use crate::http_client::aws::AwsReqwestConnector;
        use aws_config::{default_provider::credentials::DefaultCredentialsChain, provider_config::ProviderConfig};
        use opendal::Configurator;
        use reqsign_aws_v4::Credential;
        use reqsign_core::{Context, ProvideCredential, ProvideCredentialChain};

        // This is a custom AWS credential loader that uses the official AWS Rust
        // SDK config crate to load credentials. This ensures maximum compatibility
        // with AWS credential configurations. For example, OpenDAL doesn't support
        // AWS SSO temporary credentials yet.
        #[derive(Debug)]
        struct OpenDALS3CredentialProvider;

        impl ProvideCredential for OpenDALS3CredentialProvider {
            type Credential = Credential;

            async fn provide_credential(&self, _ctx: &Context) -> reqsign_core::Result<Option<Self::Credential>> {
                use aws_credential_types::provider::ProvideCredentials as _;
                use reqsign_core::time::Timestamp;
                use tokio::sync::OnceCell;

                static DEFAULT_CREDENTIAL_CHAIN: OnceCell<DefaultCredentialsChain> = OnceCell::const_new();

                let chain = DEFAULT_CREDENTIAL_CHAIN
                    .get_or_init(|| {
                        let conf = ProviderConfig::default().with_http_client(AwsReqwestConnector::new());

                        DefaultCredentialsChain::builder().configure(conf).build()
                    })
                    .await;

                let creds = chain.provide_credentials().await.map_err(|e| {
                    reqsign_core::Error::unexpected("failed to load AWS credentials via AWS SDK").with_source(e)
                })?;

                let expires_in = if let Some(expiration) = creds.expiry() {
                    let duration = expiration.duration_since(std::time::UNIX_EPOCH).map_err(|e| {
                        reqsign_core::Error::unexpected("AWS credential expiration is before the Unix epoch")
                            .with_source(e)
                    })?;
                    let seconds = i64::try_from(duration.as_secs()).map_err(|e| {
                        reqsign_core::Error::unexpected("AWS credential expiration is too large").with_source(e)
                    })?;
                    Some(Timestamp::from_second(seconds)?)
                } else {
                    None
                };

                Ok(Some(Credential {
                    access_key_id: creds.access_key_id().to_owned(),
                    secret_access_key: creds.secret_access_key().to_owned(),
                    session_token: creds.session_token().map(ToOwned::to_owned),
                    expires_in,
                }))
            }
        }

        let uri = opendal::OperatorUri::new(path, std::iter::empty::<(String, String)>())?;
        let mut config = opendal::services::S3Config::from_uri(&uri)?;

        if !uri_has_option(&uri, &["default_storage_class"]) {
            config.default_storage_class = Some("INTELLIGENT_TIERING".to_owned());
        }

        if !uri_has_option(
            &uri,
            &["enable_virtual_host_style", "aws_virtual_hosted_style_request", "virtual_hosted_style_request"],
        ) {
            config.enable_virtual_host_style = true;
        }

        let use_aws_sdk_credentials = !uri_has_credential_options(&uri, &config);
        let mut builder = config.into_builder();

        if use_aws_sdk_credentials {
            builder =
                builder.credential_provider_chain(ProvideCredentialChain::new().push(OpenDALS3CredentialProvider));
        }

        let http_transport = opendal::HttpTransporter::new(ReqwestTransport::new(HTTP_CLIENT.clone()));
        let context = opendal::OperationContext::new().with_http_transport(http_transport);
        Ok(opendal::Operator::new(builder)?.with_context(context))
    }

    fn uri_has_option(uri: &opendal::OperatorUri, names: &[&str]) -> bool {
        names.iter().any(|name| uri.options().contains_key(*name))
    }

    fn uri_has_credential_options(uri: &opendal::OperatorUri, config: &opendal::services::S3Config) -> bool {
        config.access_key_id.is_some()
            || config.secret_access_key.is_some()
            || config.session_token.is_some()
            || config.role_arn.is_some()
            || config.external_id.is_some()
            || config.role_session_name.is_some()
            || uri_has_option(uri, &["allow_anonymous", "disable_config_load", "disable_ec2_metadata"])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_local_paths() {
        assert_eq!(join_path("data", "attachments"), "data/attachments");
        assert_eq!(with_extension("data/rsa_key", "pem"), "data/rsa_key.pem");
        assert_eq!(parent("data/rsa_key.pem").as_deref(), Some("data"));
        assert_eq!(file_name("data/rsa_key.pem").as_deref(), Some("rsa_key.pem"));
    }
}

#[cfg(all(test, s3))]
mod s3_tests {
    use super::*;

    #[test]
    fn joins_s3_path_before_query_string() {
        assert_eq!(
            join_path("s3://bucket/base?region=us-west-2", "attachments"),
            "s3://bucket/base/attachments?region=us-west-2"
        );
    }

    #[test]
    fn appends_extension_before_s3_query_string() {
        assert_eq!(
            with_extension("s3://bucket/base/rsa_key?region=us-west-2", "pem"),
            "s3://bucket/base/rsa_key.pem?region=us-west-2"
        );
    }

    #[test]
    fn splits_s3_parent_and_file_name_without_query_string() {
        let path = "s3://bucket/base/config.json?region=us-west-2";

        assert_eq!(parent(path).as_deref(), Some("s3://bucket/base?region=us-west-2"));
        assert_eq!(file_name(path).as_deref(), Some("config.json"));
    }
}
