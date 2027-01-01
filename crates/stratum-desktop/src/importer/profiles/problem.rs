//! Profile failures have stable diagnostic tags independent of the UI language.
//! Never send parser errors, record keys, or the user's chosen paths to the monitor.
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Problem {
    stage: &'static str,
    code: &'static str,
    store: &'static str,
    pub(super) message: &'static str,
}

impl fmt::Display for Problem {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(crate::i18n::text(self.message))
    }
}

impl std::error::Error for Problem {}

pub(in crate::importer) fn diagnostic(error: &anyhow::Error) -> (&'static str, &'static str) {
    error
        .downcast_ref::<Problem>()
        .map_or(("profile", "unknown"), |p| (p.stage, p.code))
}

// Remember the store selected during discovery even if it cannot be read.
// Probing again in the UI could name a different store during migration.
pub(super) fn in_store(mut error: anyhow::Error, store: &'static str) -> anyhow::Error {
    if let Some(problem) = error.downcast_mut::<Problem>() {
        problem.store = store;
    }
    error
}

pub(in crate::importer) fn source_on_error(
    client: super::Client,
    error: &anyhow::Error,
) -> &'static str {
    match client {
        super::Client::Utorrent | super::Client::Bittorrent => "resume.dat",
        super::Client::Qbittorrent => error.downcast_ref::<Problem>().map_or("", |p| p.store),
    }
}

pub(super) const fn profile(code: &'static str, message: &'static str) -> Problem {
    Problem {
        stage: "profile",
        store: "",
        code,
        message,
    }
}

pub(super) const fn metadata(code: &'static str, message: &'static str) -> Problem {
    Problem {
        stage: "metadata",
        store: "",
        code,
        message,
    }
}

pub(super) const fn path(code: &'static str, message: &'static str) -> Problem {
    Problem {
        stage: "path",
        store: "",
        code,
        message,
    }
}

pub(super) const fn selection(code: &'static str, message: &'static str) -> Problem {
    Problem {
        stage: "selection",
        store: "",
        code,
        message,
    }
}

pub(super) const LIMIT: Problem = profile(
    "size_limit",
    "Профиль слишком большой для импорта за один раз",
);
pub(super) const INVALID: Problem = profile(
    "invalid_record",
    "Не удалось прочитать поля записи. Обновите профиль в исходном клиенте",
);
pub(super) const TRACKERS: Problem = profile(
    "invalid_trackers",
    "Не удалось восстановить список трекеров из профиля",
);
pub(super) const PRIVATE_TRACKERS: Problem = profile(
    "private_trackers",
    "Приватная раздача. Проверьте трекеры в исходном клиенте",
);
pub(super) const HASH: Problem = metadata(
    "hash_mismatch",
    "Хеш метаданных не совпадает с записью профиля. Выберите исходный .torrent",
);
pub(super) const MAGNET: Problem = metadata(
    "missing_torrent",
    "Нет метаданных. Сначала получите .torrent в исходном клиенте",
);
pub(super) const UNSUPPORTED: Problem =
    metadata("unsupported_format", "Для импорта нужен .torrent v1");
pub(super) const TORRENT_ENCODING: Problem = metadata(
    "invalid_bencode",
    "Не удалось разобрать .torrent. Сохраните его заново в исходном клиенте",
);
pub(super) const TORRENT_INFO: Problem = metadata(
    "invalid_info",
    "В .torrent нет словаря info. Выберите исходный .torrent",
);
pub(super) const TORRENT_PRIVATE: Problem = metadata(
    "invalid_private",
    "В .torrent неверный признак приватности. Проверьте исходные метаданные",
);
pub(super) const TORRENT_DECODE: Problem = metadata(
    "tracker_rebuild_failed",
    "Не удалось прочитать .torrent для переноса трекеров. Проверьте исходные метаданные",
);
pub(super) const TORRENT_INVALID: Problem = metadata(
    "invalid_torrent",
    "Проверьте .torrent, кодировку имён и список трекеров",
);
pub(super) const SELECTED: Problem = selection(
    "skipped_files",
    "Выбраны не все файлы. Нужна полная раздача",
);
pub(super) const PRIORITIES: Problem = selection(
    "invalid_priorities",
    "Не удалось прочитать приоритеты файлов. Выберите все файлы в исходном клиенте",
);
pub(super) const PARTIAL: Problem = selection(
    "incomplete",
    "Загрузка не завершена. Закончите её в исходном клиенте",
);
pub(super) const RENAMED: Problem = path(
    "remapped",
    "Изменены пути отдельных файлов. Восстановите структуру раздачи",
);
pub(super) const UNSAFE: Problem = path(
    "unsafe_path",
    "Нужен локальный путь без ссылок и переходов к родительской папке",
);
pub(super) const UNAVAILABLE: Problem = path("unavailable", "Файл или папка недоступны");
#[cfg(windows)]
pub(super) const DRIVE_UNAVAILABLE: Problem = path(
    "drive_unavailable",
    "Диск по сохранённому пути недоступен. Подключите его или исправьте путь в исходном клиенте",
);
