//! Newly restored read-only subset of historical immutable grant and Control v1 formats.
//! This read path never registers or provisions; repository fixture ready is not operational setup.
//! No installation, registration, grant, epoch advance, process start or native route is created.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexus_common::{
    join_proxy_package_rel_path, normalize_proxy_package_rel_path, normalize_proxy_package_rel_str,
    proxy_owned_path_metadata, read_proxy_owned_file, sha256_hex, NexusError,
    MAX_PROXY_INSTALLATION_FILE_BYTES,
};
use nexus_contracts::{
    codes, Caller, ContractError, ProxyDiscoveryError, ProxyDiscoveryHealth, ProxyErrorCode,
    ProxyPluginStatus, ProxyRegistrationSummary, ProxyStatusRequest,
};
use nexus_store::repos::proxy_state::{
    ProxyGrantRecord, ProxyGrantStatus, ProxyState, MAX_PROXY_INSTALLATION_FILES,
};
use nexus_store::repos::DaemonState;

use super::client::{system_clock_ms, ControlClock};
use super::{
    is_valid_digest, parse_control_json, ControlClient, ControlClientConfig, ControlEndpoint,
    ControlKey, ControlManifest,
};
use crate::daemon::daemon_ipc::REGISTERED_QUERY_CREDENTIAL;
use crate::daemon::AppState;

const PLUGIN_ID: &str = "egregore.proxy";
const GENERIC_PLUGIN_ID: &str = "egregore.proxy.generic";
const PACKAGE: &str = "@egregore/nexus-proxy";
const GENERIC_PACKAGE: &str = "@egregore/nexus-proxy-generic";
const MAX_PACKAGE_BYTES: usize = 16 * 1024 * 1024;

fn is_supported_proxy_plugin_id(id: &str) -> bool {
    matches!(id, PLUGIN_ID | GENERIC_PLUGIN_ID)
}

fn is_expected_proxy_package_for_plugin(plugin_id: &str, pkg: &str) -> bool {
    match plugin_id {
        PLUGIN_ID => pkg == PACKAGE,
        GENERIC_PLUGIN_ID => pkg == GENERIC_PACKAGE || pkg == PACKAGE,
        _ => false,
    }
}

/// Called only after the ordinary daemon query route has resolved and authenticated its caller.
pub async fn inspect(
    state: &AppState,
    caller: &Caller,
    req: ProxyStatusRequest,
) -> Result<ProxyPluginStatus, ContractError> {
    if !is_supported_proxy_plugin_id(&req.plugin_id) {
        return Err(ContractError {
            code: codes::INVALID_PARAMS,
            message: "unsupported plugin id; expected egregore.proxy or egregore.proxy.generic"
                .into(),
        });
    }
    let credential = REGISTERED_QUERY_CREDENTIAL
        .try_with(|value| value.clone())
        .ok()
        .flatten();
    let plugin_id = req.plugin_id.clone();
    let status = tokio::time::timeout(Duration::from_secs(5), inspect_inner(state, &plugin_id))
        .await
        .unwrap_or_else(|_| {
            unavailable_for(
                &plugin_id,
                "Nexus Proxy verification timed out; no process was started.",
            )
        });
    // A registered caller revoked while an installation/health read was held cannot publish a
    // successful authenticated answer merely because its original IPC frame was valid.
    if let Some(credential) = credential {
        credential
            .recheck(&state.store, state.identity.as_ref(), caller)
            .await
            .map_err(|_| ContractError {
                code: codes::UNAUTHORIZED,
                message: "proxy discovery caller authority changed".into(),
            })?;
    }
    Ok(status)
}

fn unavailable_for(plugin_id: &str, message: &'static str) -> ProxyPluginStatus {
    ProxyPluginStatus::unavailable(plugin_id.to_string(), message)
}

async fn inspect_inner(state: &AppState, plugin_id: &str) -> ProxyPluginStatus {
    let Ok(grants) = ProxyState::new(&state.store).list_grants().await else {
        return unavailable_for(
            plugin_id,
            "The Nexus Proxy registration could not be verified.",
        );
    };
    let grant = match select_active_grant_for_plugin(grants, plugin_id) {
        Ok(Some(grant)) => grant,
        Ok(None) => return ProxyPluginStatus::absent(plugin_id.to_string()),
        Err(reason) => return unavailable_for(plugin_id, reason),
    };
    if grant.installation.is_none() {
        return unavailable_for(
            plugin_id,
            "The Nexus Proxy grant has no verified installation identity; future separately reviewed setup must bind an installed artifact.",
        );
    }
    if !crate::daemon::home_isolation::grant_belongs_to_nexus_home(&grant, state.nexus_home_path()) {
        return unavailable_for(
            plugin_id,
            "The registered Nexus Proxy grant points outside this NEXUS_HOME and cannot be used.",
        );
    }
    let Ok(epoch) = DaemonState::new(&state.store).current_core_epoch().await else {
        return unavailable_for(
            plugin_id,
            "The Nexus Proxy daemon epoch could not be verified.",
        );
    };
    if epoch == 0 {
        return unavailable_for(
            plugin_id,
            "The Nexus Proxy daemon epoch is not initialized.",
        );
    }

    let floor = Arc::new(AtomicU64::new(system_clock_ms()));
    let regressed = Arc::new(AtomicBool::new(false));
    let clock: ControlClock = {
        let (floor, regressed) = (floor.clone(), regressed.clone());
        Arc::new(move || {
            let now = system_clock_ms();
            if now < floor.fetch_max(now, Ordering::SeqCst) {
                regressed.store(true, Ordering::SeqCst);
            }
            now
        })
    };
    let verified = match verify_files(grant.clone()).await {
        Ok(value) => value,
        Err(error) => return installation_refusal_for(plugin_id, error),
    };
    let config = ControlClientConfig {
        grant_id: grant.grant_id.clone(),
        manifest_digest: grant.manifest_digest.clone(),
        endpoint: verified.manifest.control_endpoint.clone(),
        core_epoch: epoch,
        control_key: verified.key.clone(),
        envelope_ttl_ms: 5000,
        request_timeout_ms: 1500,
        replay_fence_capacity: 64,
        clock: Some(clock.clone()),
    };
    let Ok(client) = ControlClient::new(config) else {
        return unavailable_for(
            plugin_id,
            "The registered Nexus Proxy control interface is incompatible.",
        );
    };
    let Ok(health) = client.health_discover().await else {
        if let Some(diag) =
            super::supervisor::diagnose_proxy_supervisor_paths(state.nexus_home_path(), None)
        {
            return ProxyPluginStatus::unavailable(plugin_id.to_string(), diag.summary());
        }
        return unavailable_for(
            plugin_id,
            "Nexus Proxy is installed but authenticated health is unavailable; start the separately installed plugin and inspect its status.",
        );
    };
    let expected: BTreeSet<_> = grant.protocols.iter().copied().collect();
    let observed: BTreeSet<_> = health.protocols.iter().copied().collect();
    if health.protocols.len() != observed.len() || expected != observed {
        return unavailable_for(
            plugin_id,
            "Nexus Proxy advertised protocols do not match the operator grant.",
        );
    }
    // Files and the key are rechecked after held health; changes cannot inherit the old reply.
    let current_files = match verify_files(grant.clone()).await {
        Ok(files) => files,
        Err(error) => return installation_refusal_for(plugin_id, error),
    };
    if current_files.manifest != verified.manifest || current_files.key != verified.key {
        return unavailable_for(
            plugin_id,
            "The registered Nexus Proxy identity changed during health verification.",
        );
    }
    let Ok(current) = ProxyState::new(&state.store).list_grants().await else {
        return unavailable_for(
            plugin_id,
            "The Nexus Proxy registration could not be revalidated.",
        );
    };
    // Revalidate the selection, not merely the old row: a competing active grant created
    // during held health makes this plugin ambiguous even if the original row is unchanged.
    if select_active_grant_for_plugin(current, plugin_id)
        .ok()
        .flatten()
        .as_ref()
        != Some(&grant)
    {
        return unavailable_for(
            plugin_id,
            "The Nexus Proxy registration changed during health verification.",
        );
    }
    if DaemonState::new(&state.store)
        .current_core_epoch()
        .await
        .ok()
        != Some(epoch)
    {
        return unavailable_for(
            plugin_id,
            "The Nexus Proxy daemon epoch changed during health verification.",
        );
    }
    let observed_at = clock();
    if regressed.load(Ordering::SeqCst) || observed_at > i64::MAX as u64 {
        return unavailable_for(
            plugin_id,
            "The Nexus Proxy verification clock is unavailable.",
        );
    }
    ProxyPluginStatus::Ready {
        schema_version: 1,
        plugin_id: plugin_id.to_string(),
        registration: ProxyRegistrationSummary {
            grant_id: grant.grant_id,
            manifest_sha256: grant.manifest_digest,
            package_version: verified.manifest.version,
            interface_version: health.plugin_interface,
        },
        health: ProxyDiscoveryHealth {
            instance_id: health.instance_id,
            protocols: health.protocols,
            interface_version: health.plugin_interface,
            observed_at_ms: observed_at as i64,
        },
    }
}

/// Verified active proxy control client + model listener metadata for live route admission.
pub struct ReadyProxyControl {
    pub client: ControlClient,
    pub instance_id: String,
    pub model_port: u16,
    pub protocols: Vec<nexus_contracts::ProxyProtocol>,
    pub capabilities: Option<super::hmac_signing::ProxyReportedCapabilities>,
}

/// Shared, cheaply cloneable verified proxy control handle used to rebind multiple active routes
/// concurrently after a proxy restart without repeating package verification or `/health` probes.
#[derive(Clone)]
pub struct SharedReadyProxyControl {
    pub client: std::sync::Arc<ControlClient>,
    pub instance_id: String,
    pub model_port: u16,
    pub protocols: Vec<nexus_contracts::ProxyProtocol>,
}

impl From<ReadyProxyControl> for SharedReadyProxyControl {
    fn from(value: ReadyProxyControl) -> Self {
        Self {
            client: std::sync::Arc::new(value.client),
            instance_id: value.instance_id,
            model_port: value.model_port,
            protocols: value.protocols,
        }
    }
}

/// Verify installation, key, epoch, and authenticated health for the default legacy proxy.
pub async fn resolve_ready_control(
    state: &AppState,
) -> Result<ReadyProxyControl, ProxyDiscoveryError> {
    resolve_ready_control_for(state, super::lifecycle::ProxySlot::Legacy).await
}

/// Verify installation, key, epoch, and authenticated health for a specific proxy slot
/// (`ProxySlot::Legacy` or `ProxySlot::Generic`) without starting any process or falling back.
pub async fn resolve_ready_control_for(
    state: &AppState,
    slot: super::lifecycle::ProxySlot,
) -> Result<ReadyProxyControl, ProxyDiscoveryError> {
    let plugin_id = slot.plugin_id();
    let err_unavailable = |msg: &'static str| ProxyDiscoveryError {
        code: ProxyErrorCode::ProxyUnavailable,
        message: msg.into(),
    };
    let grants = ProxyState::new(&state.store)
        .list_grants()
        .await
        .map_err(|_| err_unavailable("The Nexus Proxy registration could not be verified."))?;
    let grant = match select_active_grant_for_plugin(grants, plugin_id) {
        Ok(Some(grant)) => grant,
        Ok(None) => {
            return Err(ProxyDiscoveryError {
                code: ProxyErrorCode::ProxyNotInstalled,
                message: format!("No Nexus Proxy registration is available for {plugin_id}."),
            })
        }
        Err(reason) => return Err(err_unavailable(reason)),
    };
    if grant.installation.is_none() {
        return Err(err_unavailable(
            "The Nexus Proxy grant has no verified installation identity.",
        ));
    }
    if !crate::daemon::home_isolation::grant_belongs_to_nexus_home(&grant, state.nexus_home_path()) {
        return Err(err_unavailable(
            "The registered Nexus Proxy grant points outside this NEXUS_HOME and cannot be used.",
        ));
    }
    let epoch = DaemonState::new(&state.store)
        .current_core_epoch()
        .await
        .map_err(|_| err_unavailable("The Nexus Proxy daemon epoch could not be verified."))?;
    if epoch == 0 {
        return Err(err_unavailable(
            "The Nexus Proxy daemon epoch is not initialized.",
        ));
    }
    let verified = match verify_files(grant.clone()).await {
        Ok(value) => value,
        Err(error) => {
            return match installation_refusal_for(plugin_id, error) {
                ProxyPluginStatus::Absent { error, .. }
                | ProxyPluginStatus::Unavailable { error, .. } => Err(error),
                ProxyPluginStatus::Ready { .. } => {
                    Err(err_unavailable("Nexus Proxy verification failed."))
                }
            }
        }
    };
    let config = ControlClientConfig {
        grant_id: grant.grant_id.clone(),
        manifest_digest: grant.manifest_digest.clone(),
        endpoint: verified.manifest.control_endpoint.clone(),
        core_epoch: epoch,
        control_key: verified.key.clone(),
        envelope_ttl_ms: 15_000,
        request_timeout_ms: 3_000,
        replay_fence_capacity: 256,
        clock: None,
    };
    let client = ControlClient::new(config)
        .map_err(|_| {
            err_unavailable("The registered Nexus Proxy control interface is incompatible.")
        })?
        .with_generic_slot(slot == super::lifecycle::ProxySlot::Generic);
    let health = client.health_discover().await.map_err(|_| {
        err_unavailable(
            "Nexus Proxy is installed but authenticated health is unavailable; start the separately installed plugin.",
        )
    })?;
    let expected: BTreeSet<_> = grant.protocols.iter().copied().collect();
    let observed: BTreeSet<_> = health.protocols.iter().copied().collect();
    if health.protocols.len() != observed.len() || expected != observed {
        return Err(err_unavailable(
            "Nexus Proxy advertised protocols do not match the operator grant.",
        ));
    }
    Ok(ReadyProxyControl {
        client,
        instance_id: health.instance_id,
        model_port: verified.manifest.model_listener.port,
        protocols: health.protocols,
        capabilities: health.capabilities,
    })
}

fn select_active_grant_for_plugin(
    grants: Vec<ProxyGrantRecord>,
    plugin_id: &str,
) -> Result<Option<ProxyGrantRecord>, &'static str> {
    let matches: Vec<_> = grants
        .into_iter()
        .filter(|grant| grant.plugin_id == plugin_id)
        .collect();
    if matches.is_empty() {
        return Ok(None);
    }
    let mut active = matches
        .into_iter()
        .filter(|grant| matches!(grant.status, ProxyGrantStatus::Active { .. }));
    let grant = active
        .next()
        .ok_or("The Nexus Proxy registration is revoked; a new operator grant is required.")?;
    if active.next().is_some() {
        return Err(
            "Multiple active Nexus Proxy registrations exist; operator selection is required.",
        );
    }
    Ok(Some(grant))
}

#[derive(PartialEq, Eq)]
pub(super) struct VerifiedFiles {
    manifest: ControlManifest,
    key: ControlKey,
}

#[derive(Clone, Copy)]
pub(super) enum InstallationError {
    Missing,
    Invalid,
}

impl From<NexusError> for InstallationError {
    fn from(error: NexusError) -> Self {
        match error {
            NexusError::NotFound(_) => Self::Missing,
            _ => Self::Invalid,
        }
    }
}

fn installation_refusal_for(plugin_id: &str, error: InstallationError) -> ProxyPluginStatus {
    match error {
        InstallationError::Missing => ProxyPluginStatus::Absent {
            schema_version: 1,
            plugin_id: plugin_id.to_string(),
            error: ProxyDiscoveryError {
                code: ProxyErrorCode::ProxyNotInstalled,
                message: "The registered Nexus Proxy artifact or manifest is missing. Reinstall the separate @egregore/nexus-proxy plugin and inspect its registration.".into(),
            },
        },
        InstallationError::Invalid => unavailable_for(
            plugin_id,
            "The registered Nexus Proxy artifact, manifest or private control key could not be verified.",
        ),
    }
}

async fn verify_files(grant: ProxyGrantRecord) -> Result<VerifiedFiles, InstallationError> {
    tokio::task::spawn_blocking(move || verify_installation(&grant))
        .await
        .map_err(|_| InstallationError::Invalid)?
}

pub(super) fn verify_installation(
    grant: &ProxyGrantRecord,
) -> Result<VerifiedFiles, InstallationError> {
    let installation = grant
        .installation
        .as_ref()
        .ok_or(InstallationError::Invalid)?;
    if !is_valid_digest(&grant.manifest_digest)
        || installation.package_version.is_empty()
        || installation.package_version.len() > 128
        || installation.files.is_empty()
        || installation.files.len() > MAX_PROXY_INSTALLATION_FILES
    {
        return Err(InstallationError::Invalid);
    }
    let root = Path::new(&installation.package_root);
    let mut expected = BTreeMap::new();
    for file in &installation.files {
        let normalized =
            normalize_proxy_package_rel_str(&file.path).map_err(|_| InstallationError::Invalid)?;
        if !is_valid_digest(&file.sha256)
            || expected.insert(normalized, file.sha256.clone()).is_some()
        {
            return Err(InstallationError::Invalid);
        }
    }
    if !expected.contains_key("package.json") {
        return Err(InstallationError::Invalid);
    }
    // Validate manifest/key before absence classification. Package bytes are read only once
    // by the cumulative bounded walk below; its observed hash/extra checks dominate missing.
    match read_proxy_owned_file(Path::new(&installation.manifest_path), 64 * 1024, true) {
        Ok(bytes) => {
            if sha256_hex(&bytes) != grant.manifest_digest {
                return Err(InstallationError::Invalid);
            }
            let value =
                parse_control_json(&bytes, 64 * 1024).map_err(|_| InstallationError::Invalid)?;
            let _: ControlManifest =
                serde_json::from_value(value).map_err(|_| InstallationError::Invalid)?;
        }
        Err(NexusError::NotFound(_)) => {}
        Err(_) => return Err(InstallationError::Invalid),
    }
    // A missing or unverified key is authentication failure, never package absence.
    let key_bytes = read_proxy_owned_file(Path::new(&grant.control_secret_path), 128, true)
        .map_err(|_| InstallationError::Invalid)?;
    ControlKey::from_bytes(&key_bytes).map_err(|_| InstallationError::Invalid)?;
    verify_directory(root)?;
    let mut actual = BTreeMap::new();
    let mut total = 0;
    let mut entries = 0;
    collect_package(root, root, 0, &mut actual, &mut total, &mut entries)?;
    if actual
        .iter()
        .any(|(path, digest)| expected.get(path) != Some(digest))
    {
        return Err(InstallationError::Invalid);
    }
    if actual != expected {
        for relative in expected.keys().filter(|path| !actual.contains_key(*path)) {
            // Distinguish a missing admitted file from extra files or altered bytes. Symlinks
            // and permission failures remain invalid identities, not absent installations.
            let candidate =
                join_proxy_package_rel_path(root, relative).map_err(|_| InstallationError::Invalid)?;
            proxy_owned_path_metadata(&candidate, false)?;
        }
        return Err(InstallationError::Invalid);
    }
    let manifest = verify_manifest_package(grant, installation, &expected)?;
    let key_bytes = read_proxy_owned_file(Path::new(&grant.control_secret_path), 128, true)
        .map_err(|_| InstallationError::Invalid)?;
    let key = ControlKey::from_bytes(&key_bytes).map_err(|_| InstallationError::Invalid)?;
    Ok(VerifiedFiles { manifest, key })
}

fn verify_manifest_package(
    grant: &ProxyGrantRecord,
    installation: &nexus_store::repos::proxy_state::ProxyInstallation,
    expected: &BTreeMap<String, String>,
) -> Result<ControlManifest, InstallationError> {
    let root = Path::new(&installation.package_root);
    let manifest_bytes =
        read_proxy_owned_file(Path::new(&installation.manifest_path), 64 * 1024, true)?;
    if sha256_hex(&manifest_bytes) != grant.manifest_digest {
        return Err(InstallationError::Invalid);
    }
    let value =
        parse_control_json(&manifest_bytes, 64 * 1024).map_err(|_| InstallationError::Invalid)?;
    let manifest: ControlManifest =
        serde_json::from_value(value.clone()).map_err(|_| InstallationError::Invalid)?;
    // The newly restored canonical manifest type owns the shape. Round-trip equality rejects ignored unknown
    // keys at every nested level without maintaining a second manifest schema here.
    if serde_json::to_value(&manifest).map_err(|_| InstallationError::Invalid)? != value {
        return Err(InstallationError::Invalid);
    }
    manifest
        .control_endpoint
        .validate()
        .map_err(|_| InstallationError::Invalid)?;
    manifest
        .model_listener
        .validate()
        .map_err(|_| InstallationError::Invalid)?;
    if let ControlEndpoint::Http { host, port } = &manifest.control_endpoint {
        if host == &manifest.model_listener.host && *port == manifest.model_listener.port {
            return Err(InstallationError::Invalid);
        }
    }
    let control = match &manifest.control_endpoint {
        ControlEndpoint::Http { host, port } => format!("http://{host}:{port}"),
        ControlEndpoint::Unix { path } => format!("unix://{path}"),
    };
    let model = format!(
        "{}://{}:{}",
        manifest.model_listener.scheme, manifest.model_listener.host, manifest.model_listener.port
    );
    let capabilities: BTreeSet<_> = manifest.capabilities.iter().map(String::as_str).collect();
    let granted: BTreeSet<_> = grant
        .capabilities
        .iter()
        .map(|capability| capability.as_str())
        .collect();
    let protocols: BTreeSet<_> = manifest.protocols.iter().copied().collect();
    if manifest.plugin_interface != grant.interface_version.as_u32()
        || !is_supported_proxy_plugin_id(&manifest.id)
        || manifest.id != grant.plugin_id
        || !is_expected_proxy_package_for_plugin(&manifest.id, &manifest.package)
        || manifest.version != installation.package_version
        || control != grant.control_endpoint
        || model != grant.model_listener
        || capabilities.len() != manifest.capabilities.len()
        || capabilities != granted
        || !capabilities.contains("model.proxy")
        || !capabilities.contains("health")
        || protocols.len() != manifest.protocols.len()
        || protocols != grant.protocols.iter().copied().collect()
    {
        return Err(InstallationError::Invalid);
    }
    let package_bytes = read_proxy_owned_file(&root.join("package.json"), 64 * 1024, false)?;
    if expected.get("package.json") != Some(&sha256_hex(&package_bytes)) {
        return Err(InstallationError::Invalid);
    }
    let package =
        parse_control_json(&package_bytes, 64 * 1024).map_err(|_| InstallationError::Invalid)?;
    if package["name"].as_str() != Some(manifest.package.as_str())
        || package["version"].as_str() != Some(manifest.version.as_str())
    {
        return Err(InstallationError::Invalid);
    }
    let bin = package["bin"]["nexus-proxy"]
        .as_str()
        .ok_or(InstallationError::Invalid)?;
    let bin = normalize_proxy_package_rel_str(bin).map_err(|_| InstallationError::Invalid)?;
    if !expected.contains_key(&bin) {
        return Err(InstallationError::Invalid);
    }
    Ok(manifest)
}

/// Registration reuses exactly the discovery manifest checks and the same bounded package walk.
pub(super) fn prepare_registration(
    req: &nexus_contracts::RegisterPlugin,
) -> Result<ProxyGrantRecord, InstallationError> {
    let bytes = read_proxy_owned_file(Path::new(&req.manifest_path), 64 * 1024, true)?;
    if sha256_hex(&bytes) != req.manifest_sha256 {
        return Err(InstallationError::Invalid);
    }
    let value = parse_control_json(&bytes, 64 * 1024).map_err(|_| InstallationError::Invalid)?;
    let manifest: ControlManifest =
        serde_json::from_value(value).map_err(|_| InstallationError::Invalid)?;
    // First-registration profile: standard SemVer, with u64 major/minor/patch and the
    // canonical manifest's 128-byte bound. Preserve the exact string, never normalize it.
    if manifest.version.len() > 128 || semver::Version::parse(&manifest.version).is_err() {
        return Err(InstallationError::Invalid);
    }
    let root = Path::new(&req.package_root);
    let mut files = BTreeMap::new();
    collect_package(root, root, 0, &mut files, &mut 0, &mut 0)?;
    let installation = nexus_store::repos::proxy_state::ProxyInstallation {
        package_root: req.package_root.clone(),
        manifest_path: req.manifest_path.clone(),
        package_version: manifest.version.clone(),
        files: files
            .iter()
            .map(
                |(path, sha256)| nexus_store::repos::proxy_state::ProxyArtifactFile {
                    path: path.clone(),
                    sha256: sha256.clone(),
                },
            )
            .collect(),
    };
    let control_endpoint = match &manifest.control_endpoint {
        ControlEndpoint::Http { host, port } => format!("http://{host}:{port}"),
        ControlEndpoint::Unix { path } => format!("unix://{path}"),
    };
    if !is_supported_proxy_plugin_id(&manifest.id) {
        return Err(InstallationError::Invalid);
    }
    let grant = ProxyGrantRecord {
        grant_id: String::new(),
        plugin_id: manifest.id.clone(),
        manifest_digest: req.manifest_sha256.clone(),
        interface_version: nexus_contracts::PluginInterfaceVersion::V1,
        control_endpoint,
        model_listener: format!(
            "{}://{}:{}",
            manifest.model_listener.scheme,
            manifest.model_listener.host,
            manifest.model_listener.port
        ),
        capabilities: req.grant.clone(),
        protocols: manifest.protocols.clone(),
        control_secret_path: String::new(),
        installation: Some(installation.clone()),
        status: ProxyGrantStatus::Active {},
        created_at_ms: 0,
        updated_at_ms: 0,
    };
    verify_manifest_package(&grant, &installation, &files)?;
    Ok(grant)
}

fn verify_directory(path: &Path) -> Result<(), InstallationError> {
    let metadata = proxy_owned_path_metadata(path, false)?;
    if !metadata.is_dir() {
        return Err(InstallationError::Invalid);
    }
    Ok(())
}

fn collect_package(
    root: &Path,
    dir: &Path,
    depth: usize,
    files: &mut BTreeMap<String, String>,
    total: &mut usize,
    entries: &mut usize,
) -> Result<(), InstallationError> {
    if depth > 12 {
        return Err(InstallationError::Invalid);
    }
    verify_directory(dir)?;
    for entry in std::fs::read_dir(dir).map_err(|_| InstallationError::Invalid)? {
        let entry = entry.map_err(|_| InstallationError::Invalid)?;
        *entries += 1;
        if *entries > MAX_PROXY_INSTALLATION_FILES * 2 {
            return Err(InstallationError::Invalid);
        }
        let path: PathBuf = entry.path();
        let metadata = proxy_owned_path_metadata(&path, false)?;
        if metadata.is_dir() {
            collect_package(root, &path, depth + 1, files, total, entries)?;
        } else {
            if files.len() >= MAX_PROXY_INSTALLATION_FILES {
                return Err(InstallationError::Invalid);
            }
            let bytes = read_proxy_owned_file(&path, MAX_PROXY_INSTALLATION_FILE_BYTES, false)?;
            *total = total
                .checked_add(bytes.len())
                .ok_or(InstallationError::Invalid)?;
            if *total > MAX_PACKAGE_BYTES {
                return Err(InstallationError::Invalid);
            }
            let relative = normalize_proxy_package_rel_path(
                path.strip_prefix(root)
                    .map_err(|_| InstallationError::Invalid)?,
            )
            .map_err(|_| InstallationError::Invalid)?;
            files.insert(relative, sha256_hex(&bytes));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_store::repos::proxy_state::{ProxyArtifactFile, ProxyInstallation};

    #[cfg(unix)]
    #[test]
    fn verify_installation_accepts_windows_backslash_relative_keys_and_bin_entry() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let root_base = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
        std::fs::set_permissions(&root_base, std::fs::Permissions::from_mode(0o700)).unwrap();

        let pkg_root = root_base.join("package");
        let bin_dir = pkg_root.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::set_permissions(&pkg_root, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&bin_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

        let pkg_json_bytes = br#"{"name":"@egregore/nexus-proxy","version":"0.1.0","bin":{"nexus-proxy":"bin/nexus-proxy.mjs"}}"#.to_vec();
        let bin_bytes = b"#!/usr/bin/env node\n".to_vec();
        let pkg_json_path = pkg_root.join("package.json");
        let bin_path = bin_dir.join("nexus-proxy.mjs");
        std::fs::write(&pkg_json_path, &pkg_json_bytes).unwrap();
        std::fs::write(&bin_path, &bin_bytes).unwrap();
        std::fs::set_permissions(&pkg_json_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::set_permissions(&bin_path, std::fs::Permissions::from_mode(0o755)).unwrap();

        let manifest = ControlManifest {
            plugin_interface: 1,
            id: PLUGIN_ID.to_string(),
            package: PACKAGE.to_string(),
            version: "0.1.0".to_string(),
            control_endpoint: ControlEndpoint::Http {
                host: "127.0.0.1".to_string(),
                port: 41991,
            },
            model_listener: super::super::hmac_signing::ModelListenerEndpoint {
                scheme: "http".to_string(),
                host: "127.0.0.1".to_string(),
                port: 41992,
            },
            capabilities: vec!["health".to_string(), "model.proxy".to_string()],
            protocols: vec![nexus_contracts::ProxyProtocol::AnthropicMessages],
        };
        let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
        let manifest_digest = sha256_hex(&manifest_bytes);
        let manifest_path = root_base.join("manifest.json");
        std::fs::write(&manifest_path, &manifest_bytes).unwrap();
        std::fs::set_permissions(&manifest_path, std::fs::Permissions::from_mode(0o600)).unwrap();

        let key_path = root_base.join("control.key");
        std::fs::write(&key_path, [7u8; 32]).unwrap();
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();

        let grant = ProxyGrantRecord {
            grant_id: "0123456789abcdef0123456789abcdef".into(),
            plugin_id: PLUGIN_ID.into(),
            manifest_digest,
            interface_version: nexus_contracts::PluginInterfaceVersion::V1,
            control_endpoint: "http://127.0.0.1:41991".into(),
            model_listener: "http://127.0.0.1:41992".into(),
            capabilities: vec![
                nexus_common::ProxyCapability::Health,
                nexus_common::ProxyCapability::ModelProxy,
            ],
            protocols: vec![nexus_contracts::ProxyProtocol::AnthropicMessages],
            control_secret_path: key_path.to_string_lossy().into_owned(),
            installation: Some(ProxyInstallation {
                package_root: pkg_root.to_string_lossy().into_owned(),
                manifest_path: manifest_path.to_string_lossy().into_owned(),
                package_version: "0.1.0".into(),
                files: vec![
                    ProxyArtifactFile {
                        path: "package.json".into(),
                        sha256: sha256_hex(&pkg_json_bytes),
                    },
                    ProxyArtifactFile {
                        path: r"bin\nexus-proxy.mjs".into(),
                        sha256: sha256_hex(&bin_bytes),
                    },
                ],
            }),
            status: ProxyGrantStatus::Active {},
            created_at_ms: 1,
            updated_at_ms: 1,
        };

        assert!(
            verify_installation(&grant).is_ok(),
            "installation with Windows backslash relative key must verify against package.json bin/ entry"
        );
    }

    #[test]
    fn generic_plugin_accepts_unified_nexus_proxy_package() {
        assert!(is_expected_proxy_package_for_plugin(
            PLUGIN_ID,
            PACKAGE
        ));
        assert!(!is_expected_proxy_package_for_plugin(
            PLUGIN_ID,
            GENERIC_PACKAGE
        ));
        assert!(is_expected_proxy_package_for_plugin(
            GENERIC_PLUGIN_ID,
            PACKAGE
        ));
        assert!(is_expected_proxy_package_for_plugin(
            GENERIC_PLUGIN_ID,
            GENERIC_PACKAGE
        ));
    }
}
