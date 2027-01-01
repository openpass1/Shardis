//! Saved queue failures are localized strings and may contain private paths.
//! Export only fixed codes. A diagnostic category alone never authorizes a retry.

use stratum_core::{Entry, Status};

use crate::i18n::{AuditProblem, OLD_GEOMETRY, SEED_CONTEXT, VERIFY_CONTEXT};

pub(crate) fn can_audit(entry: &Entry) -> bool {
    let Status::Failed(message) = entry.status() else {
        return false;
    };
    entry.torrent().original.is_none()
        && entry.repair_file().is_none()
        && (crate::i18n::unconfirmed_file(message).is_some() || seed_changed(message))
}

// Only the precise source check from Shardis. The same outer message can
// also wrap an I/O failure or an actual piece checksum mismatch.
pub(crate) fn seed_changed(message: &str) -> bool {
    matches!(
        message,
        "Shardis · Не удалось проверить файлы раздачи. Файл изменился после проверки"
            | "Shardis · Could not verify the torrent files. The file changed after verification"
    )
}

pub(crate) fn failed_check(entry: &Entry) -> bool {
    // A failed post-repair scan retains its single-file scope. Resume
    // must be able to retry that scan without widening the selection.
    entry.repair_file().is_none()
        && matches!(
            reason(entry),
            Some("missing" | "repair_required" | "repair_blocked" | "audit_failed")
        )
}

pub fn reason(entry: &Entry) -> Option<&'static str> {
    let Status::Failed(message) = entry.status() else {
        return None;
    };
    if entry.needs_verification() {
        return Some("pending_check");
    }
    if can_audit(entry) && !seed_changed(message) {
        return Some("legacy_unconfirmed");
    }
    Some(classify(message))
}

fn classify(message: &str) -> &'static str {
    if seed_changed(message) {
        return "seed_changed";
    }
    if let Some(detail) = SEED_CONTEXT.iter().find_map(|&p| message.strip_prefix(p)) {
        return match detail {
            "seed piece checksum mismatch" => "seed_hash_mismatch",
            "Файл отсутствует" | "File missing" => "seed_missing",
            _ => "seed_verification_failed",
        };
    }

    // Match the old parser's whole error. Never search arbitrary text for
    // "invalid v1 piece geometry": that text can also be part of a file name.
    if OLD_GEOMETRY.contains(&message) {
        return "invalid_v1_piece_geometry";
    }
    if let Some(problem) = AuditProblem::parse(message) {
        return match problem {
            AuditProblem::Missing(_) => "missing",
            AuditProblem::Mismatch(_) => "repair_required",
        };
    }
    match message {
        "invalid v1 piece geometry"
        | "Нет данных для загрузки в раздаче v1"
        | "The v1 torrent contains no data to download"
        | "Неверный размер раздачи v1"
        | "Invalid v1 torrent size" => return "invalid_v1_piece_geometry",
        "Есть расхождения. Для докачки выберите «Восстановить»"
        | "Some pieces do not match. Choose Repair to download them." => return "repair_required",
        "Исходные файлы раздачи не прошли проверку"
        | "The original files failed verification"
        | "Исходные файлы не прошли проверку. Докачка отключена."
        | "Source files failed verification. Downloading missing data is disabled." => {
            return "original_verification_failed";
        }
        _ => {}
    }

    // These messages have a variable count or error context. Only inspect
    // the application's prefix, even when the appended detail looks familiar.
    let starts = |ru: &str, en: &str| message.starts_with(ru) || message.starts_with(en);
    if starts("Размер части v1 — ", "The v1 piece size is ")
        || starts("Число частей v1 — ", "The v1 piece count is ")
        || starts(
            "Количество хешей v1 не совпадает с размером раздачи. Ожидалось ",
            "The v1 hash count does not match the torrent size. Expected ",
        )
    {
        "invalid_v1_piece_geometry"
    } else if starts(
        "Не удалось безопасно начать докачку · ",
        "Could not safely resume downloading · ",
    ) {
        "repair_blocked"
    } else if VERIFY_CONTEXT.iter().any(|&p| message.starts_with(p)) {
        "audit_failed"
    } else if starts(
        "Ошибка проверки исходных файлов. ",
        "Could not verify the source files. ",
    ) {
        "original_verification_failed"
    } else {
        "unknown"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stratum_core::{Input, OriginalSource, Queue, Report, Torrent};

    fn fail(queue: &mut Queue, message: &str) {
        let run = queue.entries()[0].run_id().unwrap();
        let report = Report::Failed(message.into());
        queue.apply(1, Input::Report(run, report)).unwrap();
    }

    #[test]
    fn distinguishes_saved_parser_and_source_failures_in_both_languages() {
        for (message, expected) in [
            (
                "Для Shardis нужен публичный торрент v1 без гибридной разметки: invalid v1 piece geometry",
                "invalid_v1_piece_geometry",
            ),
            (
                "The v1 piece count is 90000. Shardis supports up to 65536 pieces",
                "invalid_v1_piece_geometry",
            ),
            (
                "Shardis · Не удалось проверить файлы раздачи. Файл изменился после проверки",
                "seed_changed",
            ),
            (
                "Shardis · Could not verify the torrent files. The file changed after verification",
                "seed_changed",
            ),
            (
                "Shardis · Не удалось проверить файлы раздачи. seed piece checksum mismatch",
                "seed_hash_mismatch",
            ),
            (
                "Shardis · Could not verify the torrent files. File missing",
                "seed_missing",
            ),
            (
                r"Shardis · Could not verify the torrent files. Access denied: D:\SECRET",
                "seed_verification_failed",
            ),
            (r"D:\SECRET\invalid v1 piece geometry", "unknown"),
            (
                r"Verification failed · D:\SECRET\seed piece checksum mismatch",
                "audit_failed",
            ),
            (
                r"Shardis · Не удалось проверить файлы раздачи. Файл изменился после проверки: SECRET",
                "seed_verification_failed",
            ),
            (
                "Есть расхождения. Для докачки выберите «Восстановить»",
                "repair_required",
            ),
            (
                "Missing files · 2. Open the “Files” tab or select “Repair”.",
                "missing",
            ),
            (
                "The original files failed verification",
                "original_verification_failed",
            ),
        ] {
            let mut queue = Queue::open(":memory:").unwrap();
            let torrent = Torrent::new("key", "SECRET.torrent");
            queue.apply(0, Input::Add(torrent)).unwrap();
            assert_eq!(reason(&queue.entries()[0]), None);
            fail(&mut queue, message);
            let entry = &queue.entries()[0];
            assert_eq!(reason(entry), Some(expected));
            assert_eq!(seed_changed(message), expected == "seed_changed");
            assert_eq!(can_audit(entry), expected == "seed_changed");
        }
    }

    #[test]
    fn only_ordinary_unconfirmed_files_are_legacy_failures() {
        let ru = r"Не удалось подтвердить готовый файл — D:\SECRET: Файл изменился после проверки";
        let en =
            r"Could not verify the completed file — D:\SECRET: The file changed after verification";
        let mut queue = Queue::open(":memory:").unwrap();
        let torrent = Torrent::new("key", "SECRET.torrent");
        queue.apply(0, Input::Add(torrent)).unwrap();
        fail(&mut queue, ru);
        assert!(can_audit(&queue.entries()[0]));
        assert_eq!(reason(&queue.entries()[0]), Some("legacy_unconfirmed"));
        queue.apply(1, Input::Resume("key".into())).unwrap();
        fail(&mut queue, en);
        assert!(can_audit(&queue.entries()[0]));
        assert_eq!(reason(&queue.entries()[0]), Some("legacy_unconfirmed"));
        let repair = Input::Repair {
            key: "key".into(),
            file: Some(0),
        };
        queue.apply(1, repair).unwrap();
        fail(&mut queue, en);
        assert!(!can_audit(&queue.entries()[0]));
        assert_eq!(reason(&queue.entries()[0]), Some("unknown"));

        let key = "a".repeat(40);
        let digest = "b".repeat(64);
        let mut original = Torrent::new(&key, format!("{key}.{digest}.original.torrent"));
        original.directory = Some("SECRET".into());
        original.original = Some(OriginalSource {
            files: vec!["file.bin".into()],
            digest,
            manifest_digest: "c".repeat(64),
        });
        let mut queue = Queue::open(":memory:").unwrap();
        queue.apply(0, Input::Add(original)).unwrap();
        fail(&mut queue, ru);
        assert!(!can_audit(&queue.entries()[0]));
        assert_eq!(reason(&queue.entries()[0]), Some("unknown"));
    }
}
