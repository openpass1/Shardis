//! Translate engine observations into the selected torrent's peer panel.
//! Addresses, errors and tracker URLs never form part of the summary.
use shardis::{
    engine::{Engine, Phase, Snapshot, Sources},
    swarm::Totals,
};
use slint::SharedString;
use stratum_core::{EngineKind, Status};

use super::{Row, time};

pub(super) fn estimates(engine: &Engine, key: &str, stats: Option<&Snapshot>) -> Totals {
    match engine.running_engine() {
        EngineKind::Libtorrent | EngineKind::Shardis => stats.map(|s| s.totals).unwrap_or_default(),
        EngineKind::Rqbit => engine.totals(key),
    }
}

fn count<T: ToString>(value: Option<T>) -> SharedString {
    value.map_or_else(|| "—".into(), |n| n.to_string().into())
}

// Bound the width of tracker-provided counts, even for a malformed reply.
fn estimate(value: Option<u64>) -> SharedString {
    match value {
        Some(n) if n >= 1_000_000_000_000 => crate::i18n::text("≥1 трлн").into(),
        Some(n) if n >= 1_000_000_000 => {
            crate::tr_format!("{} млрд", "{}B", n / 1_000_000_000).into()
        }
        Some(n) if n >= 1_000_000 => crate::tr_format!("{} млн", "{}M", n / 1_000_000).into(),
        n => count(n),
    }
}

pub(super) fn client(name: &str) -> String {
    name.chars()
        .filter(|ch| !ch.is_control() && !matches!(*ch, '\u{061C}' | '\u{200E}' | '\u{200F}' | '\u{2028}'..='\u{202E}' | '\u{2066}'..='\u{2069}'))
        .take(96)
        .collect()
}

fn response(value: Option<u32>, failed: bool) -> SharedString {
    if failed {
        crate::i18n::text("ошибка").into()
    } else {
        count(value)
    }
}

fn sources(s: Sources) -> String {
    let tracker = response(s.tracker, s.tracker_failed);
    let mut text = if s.private {
        crate::tr_format!(
            "Приватная раздача   ·   Трекер  {tracker}   ·   DHT и PEX отключены",
            "Private torrent   ·   Tracker  {tracker}   ·   DHT and PEX disabled"
        )
    } else {
        crate::tr_format!(
            "Трекер  {tracker}   ·   DHT  {}   ·   PEX за сеанс  {}",
            "Tracker  {tracker}   ·   DHT  {}   ·   PEX this session  {}",
            response(s.dht, s.dht_failed),
            s.pex
        )
    };
    if s.quarantined > 0 {
        text.push_str(&crate::tr_format!(
            "   ·   Исключено  {}",
            "   ·   Excluded  {}",
            s.quarantined
        ));
    }
    text
}

fn connections(s: Sources) -> SharedString {
    if s.listen_port == 0 {
        return SharedString::default();
    }
    let protocols = if s.utp_listening {
        crate::i18n::text("TCP и µTP")
    } else {
        "TCP"
    };
    let mapping = match s.port_mapping {
        Some("pending") => crate::i18n::text("проброс запрошен"),
        Some("mapped") => crate::i18n::text("порт проброшен"),
        Some("partial") => crate::i18n::text("частичный проброс"),
        Some(_) => crate::i18n::text("проброс не удался"),
        None => crate::i18n::text("автопроброс выключен"),
    };
    crate::tr_format!(
        "{protocols} {} · {mapping} · входящих {} · исходящих на раздаче {} · попыток {}",
        "{protocols} {} · {mapping} · incoming {} · outbound seed connections {} · attempts {}",
        s.listen_port,
        s.incoming,
        s.seed_outgoing,
        s.seed_dials
    )
    .into()
}

fn integrity(s: Sources) -> SharedString {
    if s.hash_failures == 0 {
        return SharedString::default();
    }
    let recovery = if s.unrecovered_pieces > 0 {
        crate::tr_format!(
            "Ждут докачки  {}",
            "Awaiting repair  {}",
            s.unrecovered_pieces
        )
    } else {
        crate::i18n::text("Части восстановлены").to_owned()
    };
    crate::tr_format!(
        "Ошибок хеша  {}   ·   {recovery}",
        "Hash failures  {}   ·   {recovery}",
        s.hash_failures
    )
    .into()
}

pub(super) fn status(status: Status<'_>, stats: Option<&Snapshot>, now: u64) -> String {
    match status {
        Status::RetryAt(at) => {
            return crate::tr_format!(
                "Нет новых данных · возврат в очередь через {}",
                "No new data · rejoining queue in {}",
                time(at.saturating_sub(now))
            );
        }
        Status::Queued => return crate::i18n::text("Ждём свободного места в очереди").into(),
        Status::Stopping => return crate::i18n::text("Закрываем соединения и файлы").into(),
        Status::Stopped => return crate::i18n::text("Задание остановлено").into(),
        // Raw errors may contain paths or a tracker response. Do not copy
        // them into network diagnostics.
        Status::Failed(_) => {
            return crate::i18n::text("Задание остановлено из-за ошибки · см. «Обзор»").into();
        }
        Status::Downloading | Status::Seeding => (),
    }
    let Some(stats) = stats else {
        return crate::i18n::text("Запускаем задание").into();
    };
    match stats.phase {
        Phase::Checking => return crate::i18n::text("Проверяем файлы перед подключением").into(),
        Phase::Ready => {
            return crate::i18n::text("Проверка завершена · ждём решения очереди").into();
        }
        Phase::Live => (),
    }
    // Backends can report a smoothed speed long after the last disconnect.
    let connected = stats.seeds > 0 || stats.peers > 0;
    if matches!(status, Status::Seeding) || stats.finished {
        return if connected && stats.upload_bps > 0 {
            crate::i18n::text("Отдаём проверенные части").into()
        } else {
            crate::i18n::text("Раздача · ждём запросов от пиров").into()
        };
    }

    let s = stats.sources.unwrap_or_default();
    if let Some(seconds) = s.retry_in {
        return match seconds {
            0 if stats.discovered > 0 && s.quarantined == stats.discovered => {
                crate::i18n::text("Все известные адреса временно исключены").into()
            }
            0 => crate::i18n::text("Ждём новую группу пиров").into(),
            seconds => crate::tr_format!(
                "Связь потеряна · новая попытка через {}",
                "Connection lost · retrying in {}",
                time(seconds)
            ),
        };
    }
    if connected && stats.download_bps > 0 {
        return if s.groups > 1 {
            crate::tr_format!(
                "Загрузка идёт · группа пиров №{}",
                "Downloading · peer group #{}",
                s.groups
            )
        } else {
            crate::i18n::text("Загрузка идёт").into()
        };
    }
    if s.connecting > 0 {
        return crate::tr_format!(
            "Устанавливаем соединения · в работе {}",
            "Connecting · {} in progress",
            s.connecting
        );
    }
    if stats.sources.is_some() && s.groups == 0 {
        return if stats.discovered == 0 {
            crate::i18n::text("Ищем адреса пиров").into()
        } else {
            crate::i18n::text("Подбираем первую группу пиров").into()
        };
    }
    if connected {
        crate::i18n::text("Ждём данные от подключённых пиров").into()
    } else if stats.discovered > 0 {
        crate::i18n::text("Адреса найдены · ждём подключения").into()
    } else {
        crate::i18n::text("Ищем адреса пиров").into()
    }
}

pub(super) fn describe(
    row: &mut Row,
    state: Status<'_>,
    stats: Option<&Snapshot>,
    totals: Totals,
    engine: EngineKind,
    now: u64,
) {
    let live = stats.filter(|s| {
        s.phase == Phase::Live
            && !row.auditing
            && matches!(state, Status::Downloading | Status::Seeding)
    });
    row.live_seeds = count(live.map(|s| s.seeds));
    row.live_peers = count(live.map(|s| s.peers));
    row.estimate_seeds = estimate(totals.seeds);
    row.estimate_peers = estimate(totals.peers);
    row.known = count(live.map(|s| s.discovered));
    row.peer_status = if row.auditing {
        crate::i18n::text("Проверяем файлы на диске").into()
    } else {
        status(state, stats, now).into()
    };
    row.connections = live
        .and_then(|s| s.sources)
        .map(connections)
        .unwrap_or_default();
    row.peer_integrity = SharedString::default();
    row.peer_sources = match live {
        None => SharedString::default(),
        Some(s) => match (engine, s.sources) {
            (EngineKind::Shardis, Some(d)) => {
                row.peer_integrity = integrity(d);
                sources(d).into()
            }
            (EngineKind::Libtorrent, _) => {
                crate::i18n::text("libtorrent · адреса в текущем списке пиров").into()
            }
            (EngineKind::Rqbit, _) => {
                crate::i18n::text("librqbit · адреса в текущем списке пиров").into()
            }
            _ => SharedString::default(),
        },
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listening_does_not_imply_reachability_or_incoming_traffic() {
        assert!(connections(Sources::default()).is_empty());
        let mut s = Sources {
            listen_port: 48001,
            seed_outgoing: 2,
            seed_dials: 6,
            ..Default::default()
        };
        let row = connections(s);
        assert!(row.contains("TCP 48001") && row.contains("входящих 0"));
        assert!(row.contains("исходящих на раздаче 2"));
        assert!(row.contains("автопроброс выключен"));
        s.port_mapping = Some("partial");
        s.utp_listening = true;
        assert!(connections(s).contains("µTP 48001 · частичный проброс"));
    }

    #[test]
    fn long_counts_and_control_characters_cannot_overrun_a_peer_row() {
        assert_eq!(estimate(Some(999_999)), "999999");
        assert_eq!(estimate(Some(1_100_000)), "1 млн");
        assert_eq!(estimate(Some(u64::MAX)), "≥1 трлн");
        assert_eq!(client("\n\rA\u{202e}B\t\u{200f}\u{2069}\0C"), "ABC");
        assert_eq!(client(&"Я".repeat(100)).chars().count(), 96);
    }

    fn transfer() -> Snapshot {
        Snapshot {
            phase: Phase::Live,
            progress_bytes: 0,
            finished: false,
            file_progress: vec![],
            download_bps: 0,
            upload_bps: 0,
            uploaded_bytes: 0,
            seeds: 4,
            peers: 2,
            discovered: 35,
            peer_rows: None,
            totals: Totals {
                seeds: Some(0),
                peers: None,
            },
            sources: Some(Sources {
                groups: 1,
                ..Default::default()
            }),
        }
    }

    #[test]
    fn a_tracker_zero_an_unknown_and_live_counts_are_independent() {
        let s = transfer();
        let mut row = Row::default();
        describe(
            &mut row,
            Status::Downloading,
            Some(&s),
            s.totals,
            EngineKind::Shardis,
            0,
        );
        assert_eq!(row.live_seeds, "4");
        assert_eq!(row.live_peers, "2");
        assert_eq!(row.estimate_seeds, "0");
        assert_eq!(row.estimate_peers, "—");
        assert_eq!(row.known, "35");
        assert!(row.peer_sources.contains("DHT  —"));
        describe(
            &mut row,
            Status::Stopped,
            None,
            Totals::default(),
            EngineKind::Shardis,
            0,
        );
        assert_eq!(row.live_seeds, "—");
        assert_eq!(row.known, "—");
        assert!(row.peer_sources.is_empty());
        assert!(row.peer_integrity.is_empty());
    }

    #[test]
    fn queue_and_network_countdowns_cannot_mask_one_another() {
        let mut s = transfer();
        s.download_bps = 500; // a speed sample can outlive a disconnect
        s.sources.as_mut().unwrap().retry_in = Some(8);
        let text = |st| status(st, Some(&s), 41);
        assert_eq!(
            text(Status::Downloading),
            "Связь потеряна · новая попытка через 8 с"
        );
        assert!(text(Status::RetryAt(113)).ends_with("1 м 12 с"));
        assert!(text(Status::RetryAt(4)).ends_with("0 с"));
        assert!(text(Status::Queued).contains("очереди"));
        assert!(!text(Status::Failed("private-marker")).contains("private-marker"));
        s.sources.as_mut().unwrap().retry_in = Some(0);
        assert!(status(Status::Downloading, Some(&s), 0).contains("новую группу"));
        s.sources.as_mut().unwrap().quarantined = s.discovered;
        assert!(status(Status::Downloading, Some(&s), 0).contains("исключены"));
        s.phase = Phase::Checking;
        assert!(status(Status::Downloading, Some(&s), 0).contains("Проверяем"));
    }

    #[test]
    fn stale_speeds_do_not_mask_a_disconnect() {
        let mut s = transfer();
        s.seeds = 0;
        s.peers = 0;
        s.upload_bps = 100;
        s.download_bps = 100;
        s.sources = None;
        assert!(status(Status::Downloading, Some(&s), 0).contains("ждём подключения"));
        assert!(status(Status::Seeding, Some(&s), 0).contains("ждём запросов"));
        s.sources = Some(Sources {
            connecting: 1,
            ..Default::default()
        });
        assert!(status(Status::Downloading, Some(&s), 0).contains("Устанавливаем"));
    }

    #[test]
    fn no_synthetic_discovery_sources_for_integrated_engines() {
        let mut s = transfer();
        s.sources = None;
        let mut row = Row::default();
        for engine in [EngineKind::Rqbit, EngineKind::Libtorrent] {
            describe(&mut row, Status::Downloading, Some(&s), s.totals, engine, 0);
            assert!(!row.peer_sources.contains("PEX"));
            assert_eq!(row.known, "35");
        }
    }

    #[test]
    fn bad_checks_are_distinct_from_peers_and_scoped_to_a_live_shardis_run() {
        let mut row = Row::default();
        let mut s = transfer();
        let info = s.sources.as_mut().unwrap();
        info.hash_failures = 4;
        info.unrecovered_pieces = 2;
        describe(
            &mut row,
            Status::Downloading,
            Some(&s),
            s.totals,
            EngineKind::Shardis,
            0,
        );
        assert!(row.peer_integrity.starts_with("Ошибок хеша  4"));
        assert!(row.peer_integrity.contains("Ждут докачки  2"));
        assert!(!row.peer_sources.contains("Исключено"));

        let info = s.sources.as_mut().unwrap();
        info.unrecovered_pieces = 0;
        info.quarantined = 1;
        describe(
            &mut row,
            Status::Seeding,
            Some(&s),
            s.totals,
            EngineKind::Shardis,
            0,
        );
        assert!(row.peer_integrity.contains("Части восстановлены"));
        assert!(row.peer_sources.contains("Исключено  1"));
        for status in [
            Status::RetryAt(120),
            Status::Stopping,
            Status::Stopped,
            Status::Failed("private-marker"),
        ] {
            describe(&mut row, status, Some(&s), s.totals, EngineKind::Shardis, 0);
            assert!(row.peer_sources.is_empty());
            assert!(row.peer_integrity.is_empty());
            assert!(!row.peer_status.contains("private-marker"));
        }
        for engine in [EngineKind::Libtorrent, EngineKind::Rqbit] {
            describe(&mut row, Status::Downloading, Some(&s), s.totals, engine, 0);
            assert!(row.peer_integrity.is_empty());
        }
        row.auditing = true;
        describe(
            &mut row,
            Status::Downloading,
            Some(&s),
            s.totals,
            EngineKind::Shardis,
            0,
        );
        assert!(row.peer_sources.is_empty());
        assert!(row.peer_integrity.is_empty());
    }

    #[test]
    fn private_transfer_shows_only_tracker_discovery() {
        let info = sources(Sources {
            private: true,
            tracker: Some(3),
            ..Default::default()
        });
        assert!(info.contains("Трекер  3") && info.contains("DHT и PEX отключены"));
        assert!(!info.contains("PEX за сеанс"));
    }

    #[test]
    fn a_failed_poll_does_not_present_old_results_as_a_new_answer() {
        let info = sources(Sources {
            tracker: Some(99),
            tracker_failed: true,
            dht: Some(0),
            pex: 2,
            quarantined: 1,
            ..Default::default()
        });
        assert!(info.contains("Трекер  ошибка") && !info.contains("99"));
        assert!(info.contains("DHT  0") && info.contains("PEX за сеанс  2"));
        assert!(info.contains("Исключено  1"));
    }
}
