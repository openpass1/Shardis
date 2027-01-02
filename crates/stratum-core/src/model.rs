use std::{num::NonZeroU32, sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};

use crate::Error;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Theme {
    #[default]
    System,
    Light,
    Dark,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Language {
    #[default]
    System,
    Russian,
    English,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum UpdateChannel {
    #[default]
    Stable,
    PreRelease,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum EngineKind {
    Libtorrent,
    Rqbit,
    #[default]
    Shardis,
}

// Queue::open writes the entire default Settings for a fresh database.
// Only pre-engine profiles omit the field. Preserve their previous backend.
fn legacy_engine() -> EngineKind {
    EngineKind::Rqbit
}

/// One aggregate budget for all uploading torrents in a session. Keep the
/// original unit for migrated profiles to avoid rounding small rates to zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum UploadLimit {
    #[default]
    Auto,
    Unlimited,
    Mbps(NonZeroU32),
    LegacyKib(NonZeroU32),
}

impl UploadLimit {
    const BYTES_PER_MEGABIT: u32 = 1_000_000 / 8;
    // libtorrent reserves INT_MAX for unlimited internal quota.
    const MAX_BYTES_PER_SECOND: u32 = i32::MAX as u32 - 1;
    pub const MAX_MBPS: u32 = Self::MAX_BYTES_PER_SECOND / Self::BYTES_PER_MEGABIT;

    /// Unknown or mixed media use the conservative budget. Libtorrent expects
    /// a signed 32-bit rate in bytes/s. Never let a large legacy value wrap.
    pub fn bytes_per_second(self, all_ssd: bool) -> Option<NonZeroU32> {
        let bytes = match self {
            Self::Auto => (if all_ssd { 50 } else { 10 }) * Self::BYTES_PER_MEGABIT,
            Self::Unlimited => return None,
            Self::Mbps(rate) => rate.get().saturating_mul(Self::BYTES_PER_MEGABIT),
            Self::LegacyKib(rate) => rate.get().saturating_mul(1024),
        };
        NonZeroU32::new(bytes.min(Self::MAX_BYTES_PER_SECOND))
    }

    fn from_profile<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Stored {
            Current(UploadLimit),
            Legacy(Option<NonZeroU32>),
        }
        Ok(match Stored::deserialize(input)? {
            Stored::Current(limit) => limit,
            Stored::Legacy(Some(rate)) => Self::LegacyKib(rate),
            // Explicit null used to mean unlimited. An absent field still
            // falls through to Settings::default and selects Auto.
            Stored::Legacy(None) => Self::Unlimited,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Palette {
    #[default]
    Ocean,
    Graphite,
    Emerald,
    Indigo,
    Neutral,
}

// Size, progress, state, down, up, ETA, seeds, peers, downloaded.
pub const DEFAULT_COLUMNS: [bool; 9] = [true, true, true, true, true, true, true, true, false];

/// Concurrency and download limits use `None` for unlimited. Timeouts are
/// positive, even while smart queueing is disabled.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    #[serde(default = "legacy_engine")]
    pub engine: EngineKind,
    /// Allow peer lookup and seed announcements for public Shardis tasks only.
    pub shardis_dht: bool,
    /// First listening port for the native engine. Zero delegates to the OS.
    pub shardis_port: u16,
    /// Router changes always require a separate opt-in.
    pub shardis_port_mapping: bool,
    pub max_downloads: Option<NonZeroU32>,
    pub smart_queue: bool,
    pub idle_secs: NonZeroU32,
    pub retry_secs: NonZeroU32,
    pub auto_start: bool,
    pub seed_after_completion: bool,
    pub download_kib_per_sec: Option<NonZeroU32>,
    #[serde(
        alias = "upload_kib_per_sec",
        deserialize_with = "UploadLimit::from_profile"
    )]
    pub upload: UploadLimit,
    pub default_directory: Option<String>,
    /// None preserves the initial single-file / folder default.
    pub create_subfolder: Option<bool>,
    pub theme: Theme,
    pub language: Language,
    pub palette: Palette,
    pub columns: [bool; 9],
    pub show_card: bool,
    pub minimize_to_tray: bool,
    pub update_channel: UpdateChannel,
    pub check_updates: bool,
    pub animations: bool,
    pub piece_map: bool,
    /// Open a movie in place of the gallery even when there is room for a side panel.
    pub library_full: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            engine: EngineKind::default(),
            shardis_dht: true,
            shardis_port: 48291,
            shardis_port_mapping: false,
            max_downloads: NonZeroU32::new(1),
            smart_queue: true,
            idle_secs: NonZeroU32::new(120).unwrap(),
            retry_secs: NonZeroU32::new(300).unwrap(),
            auto_start: true,
            seed_after_completion: true,
            download_kib_per_sec: None,
            upload: UploadLimit::default(),
            default_directory: None,
            create_subfolder: None,
            theme: Theme::System,
            language: Language::System,
            palette: Palette::Ocean,
            columns: DEFAULT_COLUMNS,
            show_card: false,
            minimize_to_tray: true,
            update_channel: UpdateChannel::Stable,
            check_updates: true,
            animations: true,
            piece_map: true,
            library_full: false,
        }
    }
}

fn blank(value: &str) -> bool {
    value.trim().is_empty() || value.contains('\0')
}

impl Settings {
    pub(crate) fn can_seed_originals(&self) -> bool {
        self.engine == EngineKind::Shardis && self.seed_after_completion
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if matches!(self.upload, UploadLimit::Mbps(n) if n.get() > UploadLimit::MAX_MBPS) {
            return Err(Error::Invalid("upload rate exceeds the engine limit"));
        }
        if self.default_directory.as_deref().is_some_and(blank) {
            return Err(Error::Invalid("empty or invalid default directory"));
        }
        Ok(())
    }
}

/// The local files in torrent order, relative to the read-only source
/// directory, and SHA-256 of the entire cached torrent document.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OriginalSource {
    pub files: Vec<String>,
    pub digest: String,
    pub manifest_digest: String,
}

const ORIGINAL_SUFFIX: &str = ".original.torrent";

impl OriginalSource {
    fn validate(&self, torrent: &Torrent, name: &str) -> Result<(), Error> {
        fn hex(s: &str, len: usize) -> bool {
            s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        }

        let bad = || Error::Invalid("invalid read-only original source");
        let stem = name.strip_suffix(ORIGINAL_SUFFIX).ok_or_else(bad)?;
        let mut fields = stem.split('.');
        if torrent.directory.is_none()
            || !torrent.files.is_empty()
            || !(hex(&torrent.key, 40) || hex(&torrent.key, 64))
            || !hex(&self.digest, 64)
            || !hex(&self.manifest_digest, 64)
            || fields.next() != Some(torrent.key.as_str())
            || fields.next() != Some(self.digest.as_str())
        {
            return Err(bad());
        }
        if let Some(suffix) = fields.next() {
            let index = suffix.parse::<u16>().map_err(|_| bad())?;
            if index == 0 || index.to_string() != suffix || fields.next().is_some() {
                return Err(bad());
            }
        }

        // Even flat v1 entries cost at least six of the 65,536 bencode
        // values per file. The adapter verifies the actual metadata and
        // filesystem identities before opening any source for reading.
        if !(1..=10_920).contains(&self.files.len()) {
            return Err(bad());
        }
        let mut paths = Vec::with_capacity(self.files.len());
        for path in &self.files {
            let mut parts = Vec::new();
            for part in path.split('/') {
                if parts.len() >= 100
                    || part.is_empty()
                    || part.ends_with(['.', ' '])
                    || part.encode_utf16().count() > 255
                    || part
                        .chars()
                        .any(|c| c.is_control() || r#"<>:"\|?*"#.contains(c))
                {
                    return Err(bad());
                }
                let upper = part.to_uppercase();
                let stem = upper.split('.').next().unwrap_or_default().trim_end();
                let devices = ["AUX", "NUL", "CON", "PRN", "CONIN$", "CONOUT$"];
                if devices.contains(&stem)
                    || ["COM", "LPT"].iter().any(|prefix| {
                        stem.strip_prefix(prefix)
                            .is_some_and(|s| s.chars().count() == 1 && "0123456789¹²³".contains(s))
                    })
                {
                    return Err(bad());
                }
                parts.push(upper);
            }
            paths.push(parts);
        }
        paths.sort_unstable();
        if paths.windows(2).any(|p| p[1].starts_with(&p[0])) {
            return Err(bad());
        }
        Ok(())
    }
}

/// The adapter supplies a canonical key (e.g. info hash). An empty file
/// list selects all files. Originals always use the full read-only layout.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Torrent {
    pub key: String,
    pub source: String,
    pub directory: Option<String>,
    pub files: Vec<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original: Option<OriginalSource>,
}

impl Torrent {
    pub fn new(key: impl Into<String>, source: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            source: source.into(),
            directory: None,
            files: vec![],
            original: None,
        }
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if blank(&self.key) || blank(&self.source) || self.directory.as_deref().is_some_and(blank) {
            return Err(Error::Invalid(
                "missing or invalid key, source or directory",
            ));
        }
        let name = self.source.rsplit(['/', '\\']).next().unwrap_or_default();
        if let Some(original) = &self.original {
            original.validate(self, name)?;
        } else if name.to_ascii_lowercase().ends_with(ORIGINAL_SUFFIX) {
            return Err(Error::Invalid("missing read-only original source"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Intent {
    Enabled,
    Stopped,
    RetryAt(u64),
    Failed(String),
}

pub(crate) const RECHECK_PENDING: &str = "Требуется проверка";

/// The display counter is not a trusted piece map. The backend must verify
/// existing data or load its own validated resume information before use.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Job {
    pub torrent: Arc<Torrent>,
    pub downloaded: u64,
    /// Cumulative payload sent, independent of file selection and verification.
    #[serde(default)]
    pub uploaded: u64,
    pub complete: bool,
    pub intent: Intent,
    /// Informational only. Never used to grant seeding or choose pieces.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_known_downloaded: Option<u64>,
    /// A previously enabled seed must pass a read-only scan before restart.
    #[serde(default)]
    pub rechecking: bool,
    /// Limit a recovery run to one file without losing the original selection.
    #[serde(default)]
    pub repair_file: Option<u32>,
    /// Present only for a single-file recovery. The last total over the
    /// original selection remains unchanged until its next full check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair_downloaded: Option<u64>,
}

impl Job {
    pub(crate) fn clear_verification(&mut self) {
        if self.torrent.original.is_some() && self.complete && self.downloaded > 0 {
            self.last_known_downloaded = Some(self.downloaded);
        }
        self.downloaded = 0;
        self.complete = false;
    }

    pub fn transfer_counter(&mut self) -> &mut u64 {
        self.repair_downloaded
            .as_mut()
            .unwrap_or(&mut self.downloaded)
    }
}

/// Unique for one attempt within a session database, including across restarts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RunId {
    pub(crate) session: i64,
    pub(crate) sequence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transfer {
    Download,
    Seed,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Run {
    pub id: RunId,
    pub transfer: Transfer,
    // The backend starts at zero on every run. A periodic save updates
    // Job::uploaded without changing this run's baseline.
    pub upload_base: u64,
    pub uploaded: u64,
    // Effective origin for the idle timeout. Keep fractions of a second
    // across ticks when a transfer reports time blocked by a local limit.
    pub idle_since: Duration,
    pub stopping: bool,
}

#[derive(Clone, Debug)]
pub struct Entry {
    pub(crate) job: Job,
    pub(crate) run: Option<Run>,
    // A temporary exception to this session's queue limit. The durable
    // intent stays Enabled so a restart resumes under the normal limit.
    pub(crate) forced: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status<'a> {
    Queued,
    Downloading,
    Seeding,
    Stopping,
    Stopped,
    RetryAt(u64),
    Failed(&'a str),
}

impl Entry {
    pub(crate) fn is_original(&self) -> bool {
        self.torrent().original.is_some()
    }

    pub fn torrent(&self) -> &Torrent {
        &self.job.torrent
    }

    /// Last known byte count for the original selection.
    pub fn downloaded(&self) -> u64 {
        self.job.downloaded
    }

    /// Total uploaded across all runs of this queue entry.
    pub fn uploaded(&self) -> u64 {
        match self.run {
            Some(run) => run.upload_base.saturating_add(run.uploaded),
            None => self.job.uploaded,
        }
    }

    /// Verified bytes of the file being repaired, excluding adjacent files.
    pub fn repair_downloaded(&self) -> Option<u64> {
        self.job.repair_downloaded
    }

    /// Byte count with the same scope as reports from this transfer.
    pub fn transfer_downloaded(&self) -> u64 {
        self.repair_downloaded().unwrap_or(self.downloaded())
    }

    pub fn last_known_downloaded(&self) -> Option<u64> {
        self.job.last_known_downloaded
    }

    pub fn needs_verification(&self) -> bool {
        self.job.rechecking
            && !matches!(&self.job.intent, Intent::Failed(reason) if reason != RECHECK_PENDING)
    }

    pub fn repair_file(&self) -> Option<u32> {
        self.job.repair_file
    }

    /// An original starts in seed mode but remains incomplete until its
    /// current run verifies every file. Status alone cannot authorize upload.
    pub fn complete(&self) -> bool {
        self.job.complete
    }

    /// This download is outside the regular queue until stopped or finished.
    pub fn forced(&self) -> bool {
        self.forced
    }

    pub fn run_id(&self) -> Option<RunId> {
        self.run.map(|run| run.id)
    }

    pub fn status(&self) -> Status<'_> {
        if let Some(run) = self.run {
            return match (run.stopping, run.transfer) {
                (true, _) => Status::Stopping,
                (false, Transfer::Download) => Status::Downloading,
                (false, Transfer::Seed) => Status::Seeding,
            };
        }
        match &self.job.intent {
            Intent::Enabled => Status::Queued,
            Intent::Stopped => Status::Stopped,
            Intent::RetryAt(at) => Status::RetryAt(*at),
            Intent::Failed(message) => Status::Failed(message),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Up,
    Down,
}

#[derive(Clone, Debug)]
pub enum Input {
    /// For an original this is explicit consent to verify and seed in Shardis.
    Add(Torrent),
    /// A locally verified read-only import. Never schedule network access.
    ImportPaused(Torrent, u64),
    AddAt {
        torrent: Torrent,
        parent: String,
        subfolder: bool,
    },
    /// Rebind an idle torrent after explicit selection and file identity
    /// checks by the adapter. Never implicitly start a transfer.
    Reconnect {
        key: String,
        directory: String,
        clear_volume_error: bool,
    },
    /// Replace the file set in place. The adapter has released exactly this
    /// run, if any. An empty canonical set represents all files, as in Add.
    ChangeFiles {
        key: String,
        files: Vec<u32>,
        released: Option<RunId>,
        /// Previous verified payload on expansion, zero if unavailable.
        /// Display only. The new selection must pass its own verification.
        retained_bytes: u64,
        /// An explicit download command enables the new selection atomically.
        resume: bool,
    },
    /// Move to the target's slot in queue order, skipping ineligible jobs.
    Reorder {
        key: String,
        target: String,
    },
    /// The adapter has released all handles before publishing this result.
    Checked {
        key: String,
        downloaded: u64,
        problem: Option<String>,
        seed: bool,
    },
    /// No reliable audit result was obtained. Keep both counters and scope.
    CheckFailed {
        key: String,
        reason: String,
    },
    Repair {
        key: String,
        file: Option<u32>,
    },
    /// Immediately after a partial Checked result and a successful reservation.
    /// Keep the audited bytes while waiting for a regular download slot.
    ResumeChecked(String),
    Stop(String),
    Resume(String),
    /// Run this job outside the download count and idle rotation. All
    /// other checks and limits still apply. Clearing restores queue order.
    SetForced {
        key: String,
        enabled: bool,
    },
    Move(String, Direction),
    /// Remove only the local queue entry, never any files.
    Forget(String),
    Configure(Settings),
    Report(RunId, Report),
    Tick,
}

#[derive(Clone, Debug)]
pub enum Report {
    /// Local verification is outside the network idle timeout.
    Checking,
    /// Reconcile persisted progress with verified, incomplete on-disk data.
    VerifiedIncomplete { downloaded: u64 },
    /// Absolute useful bytes, not a delta or a heartbeat.
    Progress { downloaded: u64 },
    /// Selected files verified. The same run can now seed until stopped.
    Completed { downloaded: u64 },
    /// Stopped (no failure) or failed after an active download. Commit the
    /// verified selected-byte count and the terminal state together.
    Interrupted {
        downloaded: u64,
        failure: Option<String>,
    },
    /// A stop acknowledgement means that the worker has released its resources.
    Stopped,
    /// The worker stopped because its storage could no longer vouch for
    /// previously verified bytes. An ordinary transport error is not enough.
    Invalidated(String),
    /// Lost a file proof on release. Keep the existing stop/seed intent.
    NeedsRecheck,
    /// A local scan of a former seed failed. Never grant a download slot.
    RecheckMismatch { downloaded: u64 },
    /// Terminal failure, including a failed start. No worker remains alive.
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
    Start {
        run: RunId,
        torrent: Arc<Torrent>,
        transfer: Transfer,
    },
    Stop {
        run: RunId,
    },
}
