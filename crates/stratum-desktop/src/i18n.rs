//! Rust-side messages share the language selected for Slint at startup.
//! Saving a different language restarts the process with a new preference.
mod catalog;

use std::sync::atomic::{AtomicBool, Ordering};
use stratum_core::Language;

static ENGLISH: AtomicBool = AtomicBool::new(false);

#[cfg(windows)]
fn user_ui_language() -> u16 {
    // SAFETY: this parameterless Windows API returns the calling user's LANGID.
    #[allow(unsafe_code)]
    unsafe {
        windows_sys::Win32::Globalization::GetUserDefaultUILanguage()
    }
}

#[cfg(not(windows))]
fn user_ui_language() -> u16 {
    0
}

fn use_english(preference: Language, lang_id: u16) -> bool {
    match preference {
        // PRIMARYLANGID ignores the region and keyboard layout.
        Language::System => lang_id & 0x03ff != 0x19,
        Language::English => true,
        Language::Russian => false,
    }
}

pub fn init(preference: Language) {
    ENGLISH.store(
        use_english(preference, user_ui_language()),
        Ordering::Relaxed,
    );
}

pub fn english() -> bool {
    ENGLISH.load(Ordering::Relaxed)
}

pub fn text(source: &str) -> &str {
    if english() {
        catalog::to_english(source)
    } else {
        source
    }
}

#[macro_export]
macro_rules! tr_format {
    ($ru:literal, $en:literal $(, $arg:expr)* $(,)?) => {
        if $crate::i18n::english() {
            format!($en $(, $arg)*)
        } else {
            format!($ru $(, $arg)*)
        }
    };
}

const UNCONFIRMED: [(&str, &str); 2] = [
    (
        "Не удалось подтвердить готовый файл — ",
        "Файл изменился после проверки",
    ),
    (
        "Could not verify the completed file — ",
        "The file changed after verification",
    ),
];

// Classification must be independent of the UI language and must not
// silently extend batch verification to other kinds of failures.
pub(crate) fn unconfirmed_file(message: &str) -> Option<&str> {
    UNCONFIRMED
        .iter()
        .find_map(|&(prefix, suffix)| message.strip_prefix(prefix)?.strip_suffix(suffix))
}

type Templates = [(&'static str, &'static str); 2];
const MISSING: Templates = [
    (
        "Отсутствует файлов · ",
        ". Откройте вкладку «Файлы» или выберите «Восстановить».",
    ),
    (
        "Missing files · ",
        ". Open the “Files” tab or select “Repair”.",
    ),
];
const MISMATCH: Templates = [
    (
        "Не прошли проверку · ",
        ". Выберите «Восстановить» для докачки.",
    ),
    (
        "Files that failed verification · ",
        ". Select “Repair” to download the affected pieces again.",
    ),
];

pub(crate) enum AuditProblem {
    Missing(usize),
    Mismatch(usize),
}

impl AuditProblem {
    pub(crate) fn parse(message: &str) -> Option<Self> {
        fn count(templates: Templates, message: &str) -> Option<usize> {
            templates.into_iter().find_map(|(prefix, suffix)| {
                let digits = message.strip_prefix(prefix)?.strip_suffix(suffix)?;
                digits
                    .bytes()
                    .all(|b| b.is_ascii_digit())
                    .then(|| digits.parse().ok())?
            })
        }
        count(MISSING, message)
            .map(Self::Missing)
            .or_else(|| count(MISMATCH, message).map(Self::Mismatch))
    }

    pub(crate) fn message(&self) -> String {
        let (templates, count) = match self {
            Self::Missing(n) => (MISSING, n),
            Self::Mismatch(n) => (MISMATCH, n),
        };
        let (prefix, suffix) = templates[usize::from(english())];
        format!("{prefix}{count}{suffix}")
    }
}

pub(crate) const OLD_GEOMETRY: [&str; 2] = [
    "Для Shardis нужен публичный торрент v1 без гибридной разметки: invalid v1 piece geometry",
    "Shardis requires a public, non-hybrid v1 torrent: invalid v1 piece geometry",
];

pub(crate) const SEED_CONTEXT: [&str; 2] = [
    "Shardis · Не удалось проверить файлы раздачи. ",
    "Shardis · Could not verify the torrent files. ",
];

pub(crate) const VERIFY_CONTEXT: [&str; 2] = ["Проверка не удалась · ", "Verification failed · "];

pub fn saved_message(message: &str) -> String {
    if OLD_GEOMETRY.contains(&message) {
        return if english() {
            "An older version rejected the v1 piece layout (invalid v1 piece geometry). Select Resume to read the metadata again. If blocked, select Check."
        } else {
            "Старая версия отклонила разметку частей v1 (invalid v1 piece geometry). Нажмите «Продолжить», чтобы заново прочитать метаданные. Если запуск заблокирован, нажмите «Проверить»."
        }.into();
    }
    if let Some(problem) = AuditProblem::parse(message) {
        return problem.message();
    }
    for contexts in [VERIFY_CONTEXT, SEED_CONTEXT] {
        if let Some(detail) = contexts.iter().find_map(|&p| message.strip_prefix(p)) {
            return format!(
                "{}{}",
                contexts[usize::from(english())],
                translate_detail(detail)
            );
        }
    }
    translate_detail(message)
}

fn translate_detail(message: &str) -> String {
    if let Some(detail) = unconfirmed_file(message) {
        let (prefix, suffix) = UNCONFIRMED[usize::from(english())];
        format!("{prefix}{detail}{suffix}")
    } else if english() {
        catalog::to_english(message).into()
    } else {
        catalog::to_russian(message).into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_ui_language_can_be_overridden() {
        assert!(!use_english(Language::System, 0x0419));
        assert!(use_english(Language::System, 0x0409));
        assert!(use_english(Language::System, 0x0411));
        assert!(use_english(Language::English, 0x0419));
        assert!(!use_english(Language::Russian, 0x0409));
    }

    #[test]
    fn old_failures_keep_their_evidence_across_language_changes() {
        let ru = "Не удалось подтвердить готовый файл — файл.mkv: Файл изменился после проверки";
        let en =
            "Could not verify the completed file — файл.mkv: The file changed after verification";
        assert_eq!(unconfirmed_file(ru), Some("файл.mkv: "));
        assert_eq!(unconfirmed_file(en), unconfirmed_file(ru));
        assert_eq!(saved_message(en), ru);
        assert!(unconfirmed_file("Could not verify the completed file — access denied").is_none());
        assert_eq!(catalog::to_english("Загрузка"), "Downloading");
        assert_eq!(catalog::to_russian("Downloading"), "Загрузка");
        assert_eq!(saved_message("example.txt"), "example.txt");
        assert_eq!(
            saved_message("Missing files · 2. Open the “Files” tab or select “Repair”."),
            AuditProblem::Missing(2).message()
        );
        assert_eq!(
            saved_message(
                "Shardis · Could not verify the torrent files. The file changed after verification"
            ),
            "Shardis · Не удалось проверить файлы раздачи. Файл изменился после проверки"
        );
        assert!(saved_message(OLD_GEOMETRY[0]).contains("Продолжить"));
        assert!(
            AuditProblem::parse("Missing files · SECRET. Open the “Files” tab or select “Repair”.")
                .is_none()
        );
    }
}
