mod peers;
#[cfg(test)]
mod repair;
#[cfg(test)]
mod sizes;
mod space;

use std::{borrow::Cow, collections::VecDeque, num::NonZeroU32, path::Path};

use anyhow::{Context, Result, ensure};
use shardis::engine::{Engine, Phase, now};
use slint::{Model, ModelRc, SharedString, VecModel};
use stratum_core::{
    EngineKind, Entry, Language, Palette, Settings, Status, Theme, UpdateChannel, UploadLimit,
};

use crate::{App, EngineChoice, Line, Options, Row, Sample, UploadMode};

pub fn model<T: Clone + 'static>(rows: Vec<T>) -> ModelRc<T> {
    ModelRc::new(VecModel::from(rows))
}

fn num(n: Option<NonZeroU32>) -> i32 {
    n.map_or(0, |n| n.get() as i32)
}

impl From<EngineKind> for EngineChoice {
    fn from(value: EngineKind) -> Self {
        match value {
            EngineKind::Libtorrent => Self::Libtorrent,
            EngineKind::Rqbit => Self::Rqbit,
            EngineKind::Shardis => Self::Shardis,
        }
    }
}

impl From<EngineChoice> for EngineKind {
    fn from(value: EngineChoice) -> Self {
        match value {
            EngineChoice::Libtorrent => Self::Libtorrent,
            EngineChoice::Rqbit => Self::Rqbit,
            EngineChoice::Shardis => Self::Shardis,
        }
    }
}

pub fn prefs(s: &Settings) -> Options {
    let (upload_mode, upload_mbps, legacy_kib) = match s.upload {
        UploadLimit::Auto => (UploadMode::Auto, 10, String::new()),
        UploadLimit::Unlimited => (UploadMode::Unlimited, 10, String::new()),
        UploadLimit::Mbps(n) => (UploadMode::Manual, n.get() as i32, String::new()),
        // Keep the original value even when it is below 1 Mbit/s or larger
        // than Slint's signed integer range.
        UploadLimit::LegacyKib(n) => (UploadMode::Legacy, 10, n.to_string()),
    };
    Options {
        limit: num(s.max_downloads),
        smart: s.smart_queue,
        idle: s.idle_secs.get() as i32,
        retry: s.retry_secs.get() as i32,
        start: s.auto_start,
        seed: s.seed_after_completion,
        download: num(s.download_kib_per_sec),
        engine: s.engine.into(),
        shardis_dht: s.shardis_dht,
        shardis_port: s.shardis_port.into(),
        shardis_port_mapping: s.shardis_port_mapping,
        upload_mode,
        upload_mbps,
        legacy_kib: legacy_kib.into(),
        folder: s.default_directory.as_deref().unwrap_or_default().into(),
        theme: match s.theme {
            Theme::System => 0,
            Theme::Light => 1,
            Theme::Dark => 2,
        },
        language: match s.language {
            Language::System => 0,
            Language::Russian => 1,
            Language::English => 2,
        },
        accent: s.palette as i32,
        motion: s.animations,
        map: s.piece_map,
        library_full: s.library_full,
        card: s.show_card,
        tray: s.minimize_to_tray,
        preview: s.update_channel == UpdateChannel::PreRelease,
        automatic: s.check_updates,
    }
}

pub fn settings(p: Options) -> Result<Settings> {
    ensure!(
        Path::new(p.folder.as_str()).is_absolute() && Path::new(p.folder.as_str()).is_dir(),
        crate::i18n::text("Выберите существующую папку загрузок")
    );
    ensure!(
        p.download == 0 || (16..=4194303).contains(&p.download),
        crate::i18n::text("Допустимый лимит приёма от 16 до 4 194 303 КиБ/с или 0")
    );
    ensure!(
        p.shardis_port == 0 || (1024..=65535).contains(&p.shardis_port),
        crate::i18n::text("Выберите порт от 1024 до 65535 или 0 для автоматического выбора")
    );
    let upload = match p.upload_mode {
        UploadMode::Auto => UploadLimit::Auto,
        UploadMode::Unlimited => UploadLimit::Unlimited,
        UploadMode::Manual => {
            ensure!(
                (1..=UploadLimit::MAX_MBPS as i32).contains(&p.upload_mbps),
                crate::tr_format!(
                    "Лимит отдачи от 1 до {} Мбит/с",
                    "Set an upload limit of 1 to {} Mbps",
                    UploadLimit::MAX_MBPS
                )
            );
            UploadLimit::Mbps(NonZeroU32::new(p.upload_mbps as u32).unwrap())
        }
        UploadMode::Legacy => UploadLimit::LegacyKib(
            p.legacy_kib
                .parse()
                .context(crate::i18n::text("Некорректный прежний лимит отдачи"))?,
        ),
    };
    let mut s = Settings {
        max_downloads: NonZeroU32::new(p.limit as u32),
        smart_queue: p.smart,
        auto_start: p.start,
        seed_after_completion: p.seed,
        download_kib_per_sec: NonZeroU32::new(p.download as u32),
        engine: p.engine.into(),
        shardis_dht: p.shardis_dht,
        shardis_port: p.shardis_port as u16,
        shardis_port_mapping: p.shardis_port_mapping,
        upload,
        default_directory: Some(p.folder.to_string()),
        theme: match p.theme {
            1 => Theme::Light,
            2 => Theme::Dark,
            _ => Theme::System,
        },
        language: match p.language {
            1 => Language::Russian,
            2 => Language::English,
            _ => Language::System,
        },
        palette: match p.accent {
            1 => Palette::Graphite,
            2 => Palette::Emerald,
            3 => Palette::Indigo,
            4 => Palette::Neutral,
            _ => Palette::Ocean,
        },
        animations: p.motion,
        piece_map: p.map,
        library_full: p.library_full,
        show_card: p.card,
        minimize_to_tray: p.tray,
        update_channel: if p.preview {
            UpdateChannel::PreRelease
        } else {
            UpdateChannel::Stable
        },
        check_updates: p.automatic,
        ..Default::default()
    };
    s.idle_secs = NonZeroU32::new(p.idle.max(1) as u32).unwrap();
    s.retry_secs = NonZeroU32::new(p.retry.max(1) as u32).unwrap();
    Ok(s)
}

pub fn upload_label(rate: Option<NonZeroU32>) -> SharedString {
    match rate.map(NonZeroU32::get) {
        None => crate::i18n::text("без ограничений").into(),
        Some(rate) if rate.is_multiple_of(125_000) => {
            crate::tr_format!("{} Мбит/с", "{} Mbps", rate / 125_000).into()
        }
        Some(rate) if rate.is_multiple_of(1024) => {
            crate::tr_format!("{} КиБ/с", "{} KiB/s", rate / 1024).into()
        }
        Some(rate) => crate::tr_format!("{} Б/с", "{} B/s", rate).into(),
    }
}

pub fn bytes(n: u64) -> String {
    let mut v = n as f64;
    let mut units = [
        crate::i18n::text("Б"),
        crate::i18n::text("КБ"),
        crate::i18n::text("МБ"),
        crate::i18n::text("ГБ"),
        crate::i18n::text("ТБ"),
        crate::i18n::text("ПБ"),
    ]
    .into_iter();
    let mut unit = units.next().unwrap();
    while v >= 1024.0
        && let Some(next) = units.next()
    {
        v /= 1024.;
        unit = next;
    }
    if v >= 100. || v.fract() < 0.05 {
        format!("{v:.0} {unit}")
    } else {
        format!("{v:.1} {unit}").replace('.', if crate::i18n::english() { "." } else { "," })
    }
}

fn upload_summary(uploaded: u64, verified: u64) -> SharedString {
    let ratio = if verified == 0 {
        "—".to_owned()
    } else {
        format!("{:.2}", uploaded as f64 / verified as f64)
            .replace('.', if crate::i18n::english() { "." } else { "," })
    };
    crate::tr_format!(
        "Отдано {}   ·   Коэффициент {ratio}",
        "Uploaded {}   ·   Ratio {ratio}",
        bytes(uploaded)
    )
    .into()
}

fn speed(n: u64) -> SharedString {
    if n == 0 {
        "—".into()
    } else {
        crate::tr_format!("{}/с", "{}/s", bytes(n)).into()
    }
}

fn time(n: u64) -> String {
    if n >= 3600 {
        crate::tr_format!("{} ч {} м", "{} h {} min", n / 3600, n % 3600 / 60)
    } else if n >= 60 {
        crate::tr_format!("{} м {} с", "{} min {} s", n / 60, n % 60)
    } else {
        crate::tr_format!("{n} с", "{n} s")
    }
}

// The queue keeps the last whole-selection result during a file repair.
// Only the remaining bytes of the active selection contribute to the ETA.
fn remaining_time(
    entry: &Entry,
    selected: u64,
    repair_size: Option<u64>,
    rate: u64,
) -> Option<u64> {
    if rate == 0 || entry.status() != Status::Downloading {
        return None;
    }
    let size = if entry.repair_file().is_some() {
        repair_size?
    } else {
        selected
    };
    Some(
        size.saturating_sub(entry.transfer_downloaded())
            .div_ceil(rate),
    )
}

// A saved seed may be checking again. Its previous completion and
// preliminary per-file counters cannot certify the current files.
fn awaiting_files(entry: &Entry, phase: Option<Phase>) -> bool {
    phase == Some(Phase::Checking)
        || ((entry.complete() || entry.torrent().original.is_some())
            && entry.run_id().is_some()
            && phase.is_none())
}

#[derive(Default)]
pub struct View {
    capacity: space::Capacity,
    pub key: String,
    pub filter: i32,
    pub tab: i32,
    column: i32,
    descending: bool,
    history: VecDeque<(u64, u64)>,
}

struct Snapshot {
    rows: Vec<Row>,
    current: Row,
    counts: Vec<i32>,
    lines: Vec<Line>,
    pieces: Vec<f32>,
    down: u64,
    up: u64,
    space: String,
    summary: String,
    history: Vec<Sample>,
}

fn line(name: impl Into<SharedString>, value: impl Into<SharedString>) -> Line {
    Line {
        name: name.into(),
        value: value.into(),
        ..Default::default()
    }
}

// Do not infer completion from addresses returned by DHT.
fn member_count(active: Option<u32>, total: Option<u64>) -> SharedString {
    match (active, total) {
        (None, None) => "—".into(),
        (Some(n), None) => format!("{n} (—)").into(),
        (Some(active), Some(total)) => format!("{active} ({total})").into(),
        (None, Some(total)) => format!("— ({total})").into(),
    }
}

#[derive(PartialOrd, Ord, PartialEq, Eq)]
enum SortValue {
    Text(String),
    Number(u128),
    Members(Option<u32>, Option<u64>),
}

fn measured<T: Ord>(a: &Option<T>, b: &Option<T>, descending: bool) -> std::cmp::Ordering {
    match (a, b) {
        (Some(a), Some(b)) if descending => b.cmp(a),
        (Some(a), Some(b)) => a.cmp(b),
        _ => b.is_some().cmp(&a.is_some()),
    }
}

impl View {
    // IDs correspond to the headers in table.slint. Unknown times and
    // populations always follow measured values, in either direction.
    pub fn sort(&mut self, column: i32) {
        self.descending = self.column == column && !self.descending;
        self.column = column;
    }

    fn sorted(&self, mut items: Vec<(Option<SortValue>, Row)>) -> Vec<Row> {
        items.sort_by(|(a, _), (b, _)| match (a, b) {
            (Some(SortValue::Members(a, a_total)), Some(SortValue::Members(b, b_total))) => {
                measured(a, b, self.descending)
                    .then_with(|| measured(a_total, b_total, self.descending))
            }
            _ => measured(a, b, self.descending),
        });
        items.into_iter().map(|(_, row)| row).collect()
    }

    fn snapshot(&mut self, engine: &Engine, sample: bool) -> Snapshot {
        let s = engine.queue.settings();
        let mut counts = vec![0; 6];
        let mut forced_downloads = 0;
        let (mut down, mut up) = (0, 0);
        let mut rows = vec![];
        let entries = engine.queue.entries();
        let eligible = |e: &&stratum_core::Entry| {
            !e.forced() && matches!(e.status(), Status::Downloading | Status::Queued)
        };
        let first = entries.iter().find(eligible).map(|e| &e.torrent().key);
        let last = entries.iter().rfind(eligible).map(|e| &e.torrent().key);
        for (index, entry) in entries.iter().enumerate() {
            let t = entry.torrent();
            let status = entry.status();
            let meta = engine.meta.get(&t.key);
            let (total, selected) = meta.map_or((0, 0), |m| m.payload_sizes(&t.files));
            let stats = entry.run_id().and_then(|id| engine.snapshot(id));
            let auditing = engine.checking(&t.key);
            let suspect = engine.entry_needs_recheck(entry);
            let audit = engine.audit(&t.key);
            let missing = audit.is_some_and(|a| !a.missing.is_empty());
            let mismatch = audit.is_some_and(|a| !a.mismatched.is_empty());
            let verifying = awaiting_files(entry, stats.map(|s| s.phase));
            let checking = auditing || verifying || stats.is_some_and(|s| s.phase == Phase::Ready);
            let live = stats.filter(|s| s.phase == Phase::Live);
            let d = live.map_or(0, |s| s.download_bps);
            let u = live.map_or(0, |s| s.upload_bps);
            let seeds = live.map_or(0, |s| s.seeds);
            let peers = live.map_or(0, |s| s.peers);
            let connected = seeds + peers;
            let totals = peers::estimates(engine, &t.key, stats);
            down += d;
            up += u;
            let (state, label) = match status {
                Status::Downloading if entry.forced() => {
                    forced_downloads += 1;
                    (1, crate::i18n::text("Вне очереди"))
                }
                Status::Downloading => (1, crate::i18n::text("Загрузка")),
                Status::Queued => (2, crate::i18n::text("В очереди")),
                Status::RetryAt(_) => (2, crate::i18n::text("Ожидание")),
                Status::Seeding => (3, crate::i18n::text("Раздача")),
                Status::Stopping => (4, crate::i18n::text("Остановка")),
                Status::Stopped => (
                    4,
                    if entry.complete() {
                        crate::i18n::text("Готово")
                    } else {
                        crate::i18n::text("Остановлено")
                    },
                ),
                Status::Failed(_) if missing && audit.is_some_and(|a| a.missing.len() == 1) => {
                    (5, crate::i18n::text("Нет файла"))
                }
                Status::Failed(_) if missing => (5, crate::i18n::text("Нет файлов")),
                Status::Failed(_) if mismatch => (5, crate::i18n::text("Расхождение")),
                Status::Failed(_) => (5, crate::i18n::text("Ошибка")),
            };
            counts[0] += 1;
            counts[state] += 1;
            if self.filter != 0 && self.filter != state as i32 {
                continue;
            }
            // A paused original has no live verification until it starts again.
            let previous = t.original.is_some() && status == Status::Stopped && !checking;
            // A completed selection certifies exactly its payload, even in
            // profiles with older piece-based counters. Never include bytes
            // from a skipped neighbour, a repair or a previous failed check.
            let stored = if previous {
                entry.last_known_downloaded().unwrap_or(entry.downloaded())
            } else if entry.complete() && !checking && !suspect {
                selected
            } else {
                entry.downloaded()
            }
            .min(selected);
            // Padding entries are absent from the file list. Look up the
            // original torrent ID, not the visible row number.
            let repair_size = entry.repair_file().and_then(|id| {
                let files = &meta?.files;
                let index = files.binary_search_by_key(&id, |f| f.id).ok()?;
                Some(files[index].size)
            });
            let eta = remaining_time(entry, selected, repair_size, d);
            let path = t.directory.as_deref().unwrap_or_default();
            let label = if checking {
                crate::i18n::text("Проверка")
            } else if suspect {
                crate::i18n::text("Нужна сверка")
            } else if entry.repair_file().is_some() && state == 1 {
                crate::i18n::text("Докачка")
            } else {
                label
            };
            let mut note = match status {
                Status::RetryAt(at) => crate::tr_format!(
                    "Нет новых данных. Возврат в очередь через {}",
                    "No new data. Returning to the queue in {}",
                    time(at.saturating_sub(now()))
                ),
                Status::Failed(msg) => crate::i18n::saved_message(msg),
                _ if checking => crate::i18n::text("Проверяем файлы на диске").into(),
                _ if t.original.is_some() => {
                    crate::i18n::text("Исходные файлы • только чтение").into()
                }
                _ if entry.complete() && audit.is_some() => {
                    crate::i18n::text("Проверено · все выбранные файлы совпадают").into()
                }
                Status::Queued if entry.forced() => {
                    crate::i18n::text("Ожидает остановки предыдущей загрузки").into()
                }
                Status::Queued => crate::i18n::text("Ожидает свободного места в очереди").into(),
                Status::Downloading
                    if connected == 0
                        || live
                            .is_some_and(|x| x.sources.is_some_and(|s| s.retry_in.is_some())) =>
                {
                    peers::status(status, live, now())
                }
                _ if entry.repair_file().is_some() => label.into(),
                _ => crate::tr_format!(
                    "Папка загрузки   ·   {path}",
                    "Download folder   ·   {path}"
                ),
            };
            if let Some(last) = entry.last_known_downloaded() {
                note = crate::tr_format!(
                    "Ранее подтверждено {}. {note}",
                    "Previously verified {}. {note}",
                    bytes(last)
                );
            }
            if suspect {
                note = crate::tr_format!(
                    "Требуется проверка. {note}",
                    "Verification required. {note}"
                );
            }
            if let (Some(n), Some(size)) = (entry.repair_downloaded(), repair_size) {
                note.push_str(&crate::tr_format!(
                    " · выбранный файл {} из {}",
                    " · selected file {} of {}",
                    bytes(n.min(size)),
                    bytes(size)
                ));
            }
            if entry.forced() {
                note.insert_str(0, crate::i18n::text("Принудительная загрузка · "));
            }
            // Most rows have every file selected. Share their formatted
            // strings across the list and both detail panes.
            let size: SharedString = meta.map_or_else(|| "—".into(), |_| bytes(total).into());
            let selected_size = if selected == total {
                size.clone()
            } else {
                bytes(selected).into()
            };
            let downloaded = if stored == selected {
                selected_size.clone()
            } else {
                bytes(stored).into()
            };
            let known = selected > 0 && !(suspect && stored == 0);
            let done = known
                && !checking
                && !suspect
                && (entry.complete() || (previous && stored == selected));
            let progress = stored as f64 / selected.max(1) as f64;
            let movable = eligible(&entry);
            let name =
                meta.map_or_else(|| shardis::metainfo::fallback_name(t), |m| m.name.as_str());
            let rank = match self.column {
                1 => Some(SortValue::Text(name.to_lowercase())),
                2 => meta.map(|_| SortValue::Number(total.into())),
                3 => known.then(|| {
                    // A provisional full count sorts below confirmed completion.
                    let fraction = ((stored as u128) << 64) / u128::from(selected);
                    SortValue::Number(if done {
                        fraction
                    } else {
                        fraction.min(u64::MAX.into())
                    })
                }),
                4 => Some(SortValue::Text(label.to_lowercase())),
                5 => (live.is_some() || totals.seeds.is_some())
                    .then_some(SortValue::Members(live.map(|_| seeds), totals.seeds)),
                6 => (live.is_some() || totals.peers.is_some())
                    .then_some(SortValue::Members(live.map(|_| peers), totals.peers)),
                7 => Some(SortValue::Number(d.into())),
                8 => Some(SortValue::Number(u.into())),
                9 => eta.map(|seconds| SortValue::Number(seconds.into())),
                10 => meta.map(|_| SortValue::Number(stored.into())),
                _ => Some(SortValue::Number(index as u128)),
            };
            rows.push((
                rank,
                Row {
                    number: (index + 1) as i32,
                    auditing,
                    stopping: status == Status::Stopping,
                    key: t.key.as_str().into(),
                    name: name.into(),
                    size,
                    selected_size,
                    downloaded,
                    upload_summary: upload_summary(entry.uploaded(), stored),
                    progress: if done { 1.0 } else { progress.min(0.99) as f32 },
                    percent: if !known {
                        "—".into()
                    } else if done {
                        "100%".into()
                    } else {
                        let percent = u128::from(stored) * 100 / u128::from(selected);
                        format!("{}%", percent.min(99)).into()
                    },
                    state: state as i32,
                    status: label.into(),
                    down: speed(d),
                    up: speed(u),
                    eta: eta.map_or_else(|| "—".into(), |seconds| time(seconds).into()),
                    path: path.into(),
                    note: note.into(),
                    seeds: member_count(live.map(|_| seeds), totals.seeds),
                    peers: member_count(live.map(|_| peers), totals.peers),
                    magnet: meta.map(|m| m.magnet_for(t).into()).unwrap_or_default(),
                    original: t.original.is_some(),
                    can_choose: t.original.is_none()
                        && meta.is_some()
                        && status != Status::Stopping
                        && entry.repair_file().is_none()
                        && !suspect
                        && !missing
                        && !mismatch,
                    file_count: meta.map_or(0, |m| {
                        if t.files.is_empty() {
                            m.files.len()
                        } else {
                            t.files.len()
                        }
                    }) as i32,
                    resume: !auditing
                        && !missing
                        && !mismatch
                        && matches!(
                            status,
                            Status::Stopped | Status::RetryAt(_) | Status::Failed(_)
                        ),
                    forced: entry.forced(),
                    can_force: t.original.is_none()
                        && !auditing
                        && !entry.complete()
                        && status != Status::Stopping
                        && (entry.forced() || (!missing && !mismatch)),
                    stop: auditing
                        || matches!(
                            status,
                            Status::Downloading
                                | Status::Queued
                                | Status::RetryAt(_)
                                | Status::Seeding
                        ),

                    raise: movable && first != Some(&t.key),
                    lower: movable && last != Some(&t.key),
                    ..Default::default()
                },
            ));
        }
        let rows = self.sorted(rows);
        let mut current = rows
            .iter()
            .find(|r| r.key.as_str() == self.key)
            .or_else(|| rows.first())
            .cloned()
            .unwrap_or_default();
        self.key = current.key.to_string();
        let mut pieces = vec![];
        let mut lines = vec![];
        if self.tab == 4 {
            lines.extend(engine.log.iter().map(|msg| line(msg.as_str(), "")));
        } else if let Some(entry) = entries.iter().find(|e| e.torrent().key == self.key) {
            let run = entry.run_id();
            let stats = run.and_then(|id| engine.snapshot(id));
            let t = entry.torrent();
            let meta = engine.meta.get(&self.key);
            if self.tab == 0
                && t.original.is_none()
                && !entry.complete()
                && !entry.needs_verification()
                && !current.auditing
                && current.state != 5
                && entry.repair_file().is_none()
                && let Some(meta) = meta
                && let Some(summary) = self.capacity.summary(t, meta)
            {
                current.note = if current
                    .note
                    .starts_with(crate::i18n::text("Папка загрузки"))
                {
                    summary.into()
                } else {
                    format!("{}\n{summary}", current.note).into()
                };
            }
            match self.tab {
                0 if s.piece_map => {
                    if let Some(id) = run
                        && let Ok(bits) = engine.pieces(id)
                    {
                        let step = bits.len().div_ceil(320).max(1);
                        pieces = bits
                            .chunks(step)
                            .map(|b| b.iter().filter(|v| **v).count() as f32 / b.len() as f32)
                            .collect();
                    }
                }
                1 => {
                    if let Some(m) = meta {
                        let checking =
                            current.auditing || awaiting_files(entry, stats.map(|s| s.phase));
                        for (index, file) in m.files.iter().enumerate() {
                            let selected =
                                t.files.is_empty() || t.files.binary_search(&file.id).is_ok();
                            let count = match entry.repair_file() {
                                Some(id) if id == file.id => entry.repair_downloaded(),
                                Some(_) => None,
                                None => stats
                                    .and_then(|s| s.file_progress.get(file.id as usize))
                                    .copied(),
                            };
                            let report = engine.audit(&self.key);
                            let missing = report.is_some_and(|a| a.missing.contains(&file.id));
                            let mismatch = report.is_some_and(|a| a.mismatched.contains(&file.id));
                            let in_scope = entry.repair_file().is_none_or(|id| id == file.id);
                            let done = selected
                                && !checking
                                && entry.repair_file().is_none()
                                && !missing
                                && !mismatch
                                && (entry.complete() || count == Some(file.size));
                            let status = if !selected {
                                crate::i18n::text("Пропущен")
                            } else if checking {
                                crate::i18n::text("Проверка")
                            } else if missing {
                                crate::i18n::text("Отсутствует")
                            } else if mismatch {
                                crate::i18n::text("Расхождение")
                            } else if done {
                                crate::i18n::text("Готово")
                            } else if !in_scope {
                                crate::i18n::text("Ожидает")
                            } else {
                                current.status.as_str()
                            };
                            let mut item = line(file.name.as_str(), status);
                            item.id = file.id as i32;
                            item.missing = missing;
                            item.problem = missing || mismatch;
                            item.size = bytes(file.size).into();
                            item.progress = if !selected || missing {
                                "—".into()
                            } else if done {
                                "100%".into()
                            } else if let Some(n) = count {
                                format!("{}%", (n.saturating_mul(100) / file.size.max(1)).min(99))
                                    .into()
                            } else {
                                "—".into()
                            };
                            item.file = true;
                            item.selected = selected;
                            item.complete = done;
                            item.empty_file = file.size == 0;
                            let local = t
                                .original
                                .as_ref()
                                .and_then(|o| o.files.get(index))
                                .unwrap_or(&file.name);
                            item.path = Path::new(current.path.as_str())
                                .join(local.replace('/', std::path::MAIN_SEPARATOR_STR))
                                .to_string_lossy()
                                .as_ref()
                                .into();
                            lines.push(item);
                        }
                    }
                }
                2 => {
                    peers::describe(
                        &mut current,
                        entry.status(),
                        stats,
                        peers::estimates(engine, &t.key, stats),
                        engine.running_engine(),
                        now(),
                    );
                    if let Some(id) = run
                        && stats.is_some_and(|s| s.phase == Phase::Live)
                    {
                        let rows = stats.and_then(|s| s.peer_rows.as_deref()).map_or_else(
                            || engine.connected_peers(id).map(Cow::Owned),
                            |rows| Ok(Cow::Borrowed(rows)),
                        );
                        match rows {
                            Ok(peers) => {
                                for peer in peers.iter() {
                                    lines.push(line(
                                        format!(
                                            "{}    {}",
                                            peer.address,
                                            peers::client(&peer.client)
                                        ),
                                        format!(
                                            "↓ {}     ↑ {}",
                                            bytes(peer.downloaded),
                                            bytes(peer.uploaded)
                                        ),
                                    ));
                                }
                                lines.sort_by(|a, b| a.name.as_str().cmp(b.name.as_str()));
                            }
                            Err(_) => lines
                                .push(line(crate::i18n::text("Список подключений недоступен"), "")),
                        }
                    }
                }
                3 => {
                    if let Some(m) = meta {
                        lines.extend(m.trackers.iter().map(|host| line(host.as_str(), "")));
                    }
                }
                _ => (),
            }
        }
        if self.tab != 0 && lines.is_empty() {
            lines.push(line(
                match self.tab {
                    2 => crate::i18n::text("Нет подключённых пиров"),
                    3 => crate::i18n::text("Трекеры не указаны"),
                    4 => crate::i18n::text("Событий пока нет"),
                    _ => crate::i18n::text("Метаданные недоступны"),
                },
                "",
            ));
        }
        if sample || self.history.is_empty() {
            self.history.push_back((down, up));
            if self.history.len() > 60 {
                self.history.pop_front();
            }
        }
        let scale = self
            .history
            .iter()
            .map(|&(d, u)| d.max(u))
            .max()
            .unwrap_or(1)
            .max(1) as f32;
        let mut history = vec![Sample::default(); 60 - self.history.len()];
        history.extend(self.history.iter().map(|&(d, u)| Sample {
            down: d as f32 / scale,
            up: u as f32 / scale,
        }));
        let folder = if current.path.is_empty() {
            s.default_directory.as_deref().unwrap_or_default()
        } else {
            current.path.as_str()
        };
        let space = fs2::available_space(folder)
            .map(bytes)
            .unwrap_or_else(|_| "—".into());
        let limit = s
            .max_downloads
            .map_or_else(|| "∞".into(), |n| n.to_string());
        let hint = if self.column != 0 && self.tab != 1 {
            crate::i18n::text("Для перетаскивания нажмите «№»   ·   ")
        } else {
            ""
        };
        let summary = if forced_downloads == 0 {
            crate::tr_format!(
                "{hint}Активных загрузок   {} из {limit}",
                "{hint}Active downloads   {} of {limit}",
                counts[1]
            )
        } else {
            crate::tr_format!(
                "Загрузки   {} из {limit} + {forced_downloads} вне лимита",
                "Downloads   {} of {limit} + {forced_downloads} forced",
                counts[1] - forced_downloads
            )
        };
        Snapshot {
            rows,
            current,
            counts,
            lines,
            pieces,
            down,
            up,
            space,
            summary,
            history,
        }
    }

    pub fn render(&mut self, engine: &Engine, ui: &slint::Weak<App>, sample: bool) {
        let snap = self.snapshot(engine, sample);
        let suspect_count = engine.suspect_count() as i32;
        let options = prefs(engine.queue.settings());
        let running_engine = engine.running_engine().into();
        let active_upload = upload_label(engine.upload_limit_bps());
        let columns = engine.queue.settings().columns;
        let (filter, tab) = (self.filter, self.tab);
        let (column, descending) = (self.column, self.descending);
        let _ = ui.upgrade_in_event_loop(move |app| {
            if app.get_prefs() != options {
                app.set_prefs(options);
            }
            app.set_running_engine(running_engine);
            app.set_suspect_count(suspect_count);
            app.set_active_upload(active_upload);
            if !app.get_columns().iter().eq(columns) {
                app.set_columns(model(columns.to_vec()));
            }
            if app.get_dragging() || !crate::table_rows::sync(&app, &snap.rows, &snap.current) {
                return;
            }
            app.set_sort_column(column);
            app.set_descending(descending);
            app.set_filter(filter);
            app.set_tab(tab);
            app.set_current(snap.current);
            let rows = app.get_rows();
            if rows.row_count() != snap.rows.len() {
                app.set_rows(model(snap.rows));
            } else {
                for (idx, row) in snap.rows.into_iter().enumerate() {
                    if rows.row_data(idx).as_ref() != Some(&row) {
                        rows.set_row_data(idx, row);
                    }
                }
            }
            if !app.get_lines().iter().eq(snap.lines.iter().cloned()) {
                app.set_lines(model(snap.lines));
            }
            crate::file_rows::sync(&app);
            if !app.get_pieces().iter().eq(snap.pieces.iter().copied()) {
                app.set_pieces(model(snap.pieces));
            }
            app.set_counts(model(snap.counts));
            app.set_history(model(snap.history));
            app.set_down(crate::tr_format!("{}/с", "{}/s", bytes(snap.down)).into());
            app.set_up(crate::tr_format!("{}/с", "{}/s", bytes(snap.up)).into());
            app.set_space(snap.space.into());
            app.set_summary(snap.summary.into());
        });
    }
}

pub fn graph(history: ModelRc<Sample>, down: slint::Color, up: slint::Color) -> slint::Image {
    use std::fmt::Write;
    let mut svg =
        String::from(r#"<svg xmlns="http://www.w3.org/2000/svg" width="153" height="58">"#);
    for (upload, color) in [(false, down), (true, up)] {
        let mut points = String::new();
        for (i, s) in history.iter().enumerate() {
            let v = if upload { s.up } else { s.down };
            let _ = write!(points, "{:.2},{:.2} ", i as f32 * 153. / 59., 56. - v * 52.);
        }
        let hex = format!(
            "#{:02x}{:02x}{:02x}",
            color.red(),
            color.green(),
            color.blue()
        );
        let _ = write!(
            svg,
            r#"<polygon points="0,58 {points}153,58" fill="{hex}" opacity="0.09"/><polyline points="{points}" stroke="{hex}" stroke-width="1.6" stroke-linejoin="round" fill="none"/>"#
        );
    }
    svg.push_str("</svg>");
    slint::Image::load_from_svg_data(svg.as_bytes()).unwrap_or_default()
}

#[test]
fn upload_ratio_uses_verified_bytes_and_handles_an_empty_selection() {
    assert!(upload_summary(1536, 1024).ends_with("1,50"));
    assert!(upload_summary(0, 0).ends_with('—'));
    assert!(upload_summary(1, 0).ends_with('—'));
}

#[test]
fn active_and_estimated_counts_are_distinct() {
    assert_eq!(member_count(Some(3), Some(120)).as_str(), "3 (120)");
    assert_eq!(member_count(Some(3), Some(2)).as_str(), "3 (2)");
    assert_eq!(member_count(Some(3), Some(0)).as_str(), "3 (0)");
    assert_eq!(member_count(None, Some(5)).as_str(), "— (5)");
    assert_eq!(member_count(Some(0), Some(0)).as_str(), "0 (0)");
    assert_eq!(member_count(Some(2), None).as_str(), "2 (—)");
    assert_eq!(member_count(None, None).as_str(), "—");
}

#[tokio::test]
async fn forced_download_is_visible_and_counted_separately_across_filters() -> Result<()> {
    use stratum_core::{Input, Queue, Report, Torrent};

    let profile = tempfile::tempdir()?;
    let mut q = Queue::open(":memory:")?;
    q.apply(
        0,
        Input::Configure(Settings {
            engine: EngineKind::Shardis,
            ..Default::default()
        }),
    )?;
    let mut engine = Engine::open(q, profile.path()).await?;
    let mut view = View {
        key: "second".into(),
        ..Default::default()
    };
    for key in ["first", "second", "third"] {
        engine
            .queue
            .apply(0, Input::Add(Torrent::new(key, format!("{key}.torrent"))))?;
    }
    let row = view.snapshot(&engine, false).current;
    assert!(row.can_force && !row.forced && row.raise && row.lower);
    engine.queue.apply(
        1,
        Input::SetForced {
            key: "second".into(),
            enabled: true,
        },
    )?;
    let snap = view.snapshot(&engine, false);
    let row = snap.current;
    assert_eq!(snap.counts, [3, 2, 1, 0, 0, 0]);
    assert_eq!(row.status, "Вне очереди");
    assert!(row.forced && row.stop && row.can_force && !row.raise && !row.lower);
    assert!(row.note.starts_with("Принудительная загрузка"));
    view.filter = 2;
    let queued = view.snapshot(&engine, false);
    assert_eq!(queued.rows.len(), 1);
    assert_eq!(queued.current.key, "third");
    assert_eq!(queued.summary, "Загрузки   1 из 1 + 1 вне лимита");

    let run = engine.queue.entries()[1].run_id().unwrap();
    engine
        .queue
        .apply(2, Input::Report(run, Report::Completed { downloaded: 200 }))?;
    view.filter = 3;
    let seed = view.snapshot(&engine, false);
    assert!(!seed.current.forced && !seed.current.can_force);
    assert_eq!(seed.summary, "Активных загрузок   1 из 1");
    Ok(())
}

#[test]
fn sort_is_numeric_stable_and_keeps_unknown_values_last() {
    let mut view = View::default();
    let rows = || {
        [(1, Some(1024)), (2, None), (3, Some(950)), (4, Some(950))]
            .into_iter()
            .map(|(number, bytes)| {
                (
                    bytes.map(SortValue::Number),
                    Row {
                        number,
                        ..Default::default()
                    },
                )
            })
            .collect()
    };
    let numbers = |v: &View| {
        v.sorted(rows())
            .into_iter()
            .map(|row| row.number)
            .collect::<Vec<_>>()
    };
    view.sort(2);
    assert_eq!(numbers(&view), [3, 4, 1, 2]);
    view.sort(2);
    assert_eq!(numbers(&view), [1, 3, 4, 2]);
    view.sort(0);
    assert!(!view.descending);
}

#[test]
fn member_sort_preserves_unknown_counts_in_both_directions() {
    let mut view = View::default();
    let sorted = |view: &View| {
        let rows = [
            (1, Some(SortValue::Members(None, Some(15)))),
            (2, Some(SortValue::Members(Some(0), Some(2)))),
            (3, Some(SortValue::Members(Some(0), None))),
            (4, Some(SortValue::Members(Some(3), Some(5)))),
            (5, None),
            (6, Some(SortValue::Members(Some(0), Some(4)))),
        ]
        .into_iter()
        .map(|(number, rank)| {
            (
                rank,
                Row {
                    number,
                    ..Default::default()
                },
            )
        })
        .collect();
        view.sorted(rows)
            .into_iter()
            .map(|row| row.number)
            .collect::<Vec<_>>()
    };
    view.sort(5);
    assert_eq!(sorted(&view), [2, 6, 3, 4, 1, 5]);
    view.sort(5);
    assert_eq!(sorted(&view), [4, 6, 2, 3, 1, 5]);
}
