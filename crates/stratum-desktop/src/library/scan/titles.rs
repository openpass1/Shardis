//! Search aliases only. Never change the stored title or the grouping key.
use super::names::{number, part, release_mark};

pub(in super::super) fn lookup_titles(title: &str) -> Vec<String> {
    bilingual(title).unwrap_or_else(|| vec![title.to_owned()])
}

// Only lookup_titles can establish a match. The worker consumes these
// discovery requests in order, stopping at the first confident result.
pub(in super::super) fn lookup_queries(title: &str, year: Option<i32>) -> Vec<String> {
    const LIMIT: usize = 3;
    let mut queries = lookup_titles(title);
    if year.is_some()
        && let Some(extra) = queries.iter().find_map(|s| discovery(s))
    {
        queries.extend(extra.into_iter().take(LIMIT - queries.len()));
    }
    queries
}

fn article(word: &str) -> bool {
    matches!(word.to_ascii_lowercase().as_str(), "a" | "an" | "the")
}

fn discovery(title: &str) -> Option<Vec<String>> {
    if title.contains(['/', '\\']) || title.chars().any(char::is_control) {
        return None;
    }
    let words = title.split_whitespace().collect::<Vec<_>>();
    if let [lead, name] = words.as_slice()
        && article(lead)
        && name.len() >= 4
        && name.chars().all(|c| c.is_ascii_alphabetic())
        && !part(name)
    {
        return Some(vec![(*name).to_owned()]);
    }
    // A single series name followed by an article often marks a lost
    // colon. Try the full alternate spelling before a distinct subtitle.
    if let [series, lead, _, _, ..] = words.as_slice()
        && article(lead)
        && let stem = series.trim_end_matches(':')
        && stem.len() >= 4
        && stem.chars().all(|c| c.is_ascii_alphabetic())
        && !part(stem)
    {
        let subtitle = words[1..].join(" ");
        let colon = if series.ends_with(':') { "" } else { ":" };
        return Some(vec![format!("{stem}{colon} {subtitle}"), subtitle]);
    }
    let start = usize::from(article(words.first()?));
    let end = if let Some(i) = words.iter().position(|word| word.ends_with(':')) {
        i + 1
    } else {
        // Dots in release names frequently replace the colon before a
        // subtitle. Keep an article and at most two words in that case.
        let part_at = words
            .windows(2)
            .position(|w| part(w[0]) && number(w[1]).is_some())
            .unwrap_or(words.len());
        let lead = words.get(start)?;
        let single =
            lead.contains('-') && lead.chars().filter(|ch| ch.is_alphabetic()).count() >= 6;
        part_at.min(start + if single { 1 } else { 2 })
    };
    if end <= start || end >= words.len() {
        return None;
    }
    let prefix = words[..end].join(" ");
    let prefix = prefix.trim_end_matches([' ', ':', '-', '–', '—']);
    let letters = prefix.chars().filter(|ch| ch.is_alphabetic()).count();
    (letters >= 5 && !part(words[end - 1]) && !article(words[end - 1]))
        .then(|| vec![prefix.to_owned()])
}

fn bilingual(title: &str) -> Option<Vec<String>> {
    if title.contains(['/', '\\']) || title.chars().any(char::is_control) {
        return None;
    }
    let words: Vec<_> = title.split_whitespace().collect();
    // Narrowly recognize a two-digit collection index. Do not remove
    // numbers from a single title, titles like "007", or times like "01:30".
    let start = usize::from(matches!(
        words.first()?.trim_end_matches('.').as_bytes(),
        [b'0', b'1'..=b'9']
    ));
    let words = &words[start..];
    // Old catalog titles may retain release tags. Words such as "Dual"
    // and "Multi" can themselves be titles, so keep ambiguous tokens.
    let end = (2..words.len())
        .find(|&index| {
            let word = words[index].trim_matches(['[', ']']).to_ascii_lowercase();
            let next = words
                .get(index + 1)
                .copied()
                .unwrap_or("")
                .to_ascii_lowercase();
            !matches!(word.as_str(), "dual" | "multi" | "rus" | "eng" | "repack")
                && release_mark(&word, &next)
        })
        .unwrap_or(words.len());
    let words = &words[..end];
    let last = *words.last()?;
    let mut language = None;
    let mut boundary = None;
    let mut letters = [0usize; 2];
    for (index, &word) in words.iter().enumerate() {
        // "Часть I The ..." belongs to the first title. A standalone
        // English "I" at the beginning of the second title stays there.
        if number(word).is_some() && (index == 0 || part(words[index - 1]) || word == last) {
            continue;
        }
        let mut in_word = false;
        for ch in word.chars().filter(|ch| ch.is_alphabetic()) {
            let latin = match ch {
                'a'..='z' | 'A'..='Z' | '\u{00c0}'..='\u{024f}' => true,
                '\u{0400}'..='\u{052f}' => false,
                _ => return None,
            };
            if language.is_some_and(|prev| prev != latin) {
                // Multiple switches or mixed-script words can be a
                // single name. Don't extract tempting partial matches.
                if in_word || boundary.is_some() {
                    return None;
                }
                boundary = Some(index);
            }
            language = Some(latin);
            letters[usize::from(latin)] += 1;
            in_word = true;
        }
    }
    let mut split = boundary?;
    if letters.into_iter().any(|count| count < 3) {
        return None;
    }
    // Repeated leading numbers start both translations, rather than
    // ending the first one. Keep trailing sequel numbers on both sides.
    if split > 1 && words[0] == words[split - 1] && number(words[0]).is_some() {
        split -= 1;
    }
    let (a, b) = words.split_at(split);
    let clean = |words: &[&str]| {
        words
            .join(" ")
            .trim_matches([' ', '-', '–', '—', '|', '(', ')', '[', ']'])
            .to_owned()
    };
    let (a, b) = (clean(a), clean(b));
    let fragment = |s: &str| {
        s.split_whitespace().next().is_some_and(part)
            || matches!(
                s.to_ascii_lowercase().as_str(),
                "the" | "eng" | "rus" | "hdr" | "uhd"
            )
    };
    let suffix = |s: &str| s.split_whitespace().next_back().and_then(number);
    if fragment(&a) || fragment(&b) || suffix(&a) != suffix(&b) {
        return None;
    }
    Some(if language? { vec![b, a] } else { vec![a, b] })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bilingual_collection_numbers_and_parts_are_search_aliases_only() {
        for (input, en, ru) in [
            (
                "01 Звёздный порт The Star Port",
                "The Star Port",
                "Звёздный порт",
            ),
            (
                "02. Лунный луч — Moon Ray [1080p] x265",
                "Moon Ray",
                "Лунный луч",
            ),
            (
                "03 Снежный путь Часть I The Snow Trail Part 1",
                "The Snow Trail Part 1",
                "Снежный путь Часть I",
            ),
            (
                "04 Снежный путь Часть II The Snow Trail Part 2",
                "The Snow Trail Part 2",
                "Снежный путь Часть II",
            ),
            (
                "05 Amber Sun Part I Янтарное солнце Часть 1",
                "Amber Sun Part I",
                "Янтарное солнце Часть 1",
            ),
            (
                "Тихая река 2 Still River 2",
                "Still River 2",
                "Тихая река 2",
            ),
            ("12 шагов 12 Steps", "12 Steps", "12 шагов"),
            ("Я помню I Remember", "I Remember", "Я помню"),
            ("Двойник Dual", "Dual", "Двойник"),
        ] {
            assert_eq!(lookup_titles(input), [en, ru], "{input}");
        }
    }

    #[test]
    fn preserve_short_numeric_and_ambiguous_names() {
        for input in [
            "01",
            "01:30",
            "01 Имя",
            "III Город",
            "Ночь HDR",
            "Лето ENG",
            "007",
            "007 Agent",
            "1917",
            "12 Steps",
            "2",
            "Part I",
            "City 2",
            "Снег Часть II",
            "Я I",
            "Она It",
            "Снег Part II",
            "Снег Часть I Snow Part 2",
            "Снег 2 Snow",
            "СнегWhite",
            "Ночь Test Ночь",
            "01 Искра Flame/Video",
            "01 Зима Winter\nsecret",
        ] {
            assert_eq!(lookup_titles(input), [input], "{input}");
        }
    }

    #[test]
    fn only_a_dated_release_gets_one_extra_series_query() {
        let name = "04 Снежный путь Лавина Часть II The Snow Trail Avalanche Part 2";
        assert_eq!(
            lookup_queries(name, Some(2018)),
            [
                "The Snow Trail Avalanche Part 2",
                "Снежный путь Лавина Часть II",
                "The Snow Trail"
            ]
        );
        assert_eq!(lookup_queries(name, None), lookup_titles(name));
        for (name, prefix) in [
            ("Star Port: Light Beyond", "Star Port"),
            ("Лунный луч Часть II", "Лунный луч"),
            ("The Desert: A Journey", "The Desert"),
            ("Hero-Knight Morning Sun", "Hero-Knight"),
            ("The Desert Moon Tide: A Journey", "The Desert Moon Tide"),
            ("Snow Trail Beyond", "Snow Trail"),
        ] {
            assert_eq!(lookup_queries(name, Some(2018)), [name, prefix]);
        }
        for title in [
            "The",
            "Star Port",
            "I Remember",
            "12",
            "It Part 2",
            "One/Two Three Four",
        ] {
            assert_eq!(lookup_queries(title, Some(2018)), [title]);
        }
    }

    #[test]
    fn article_and_subtitle_queries_are_dated_and_never_used_as_proof() {
        let title = "Spirits The Possession of Winter Manor";
        let punctuated = "Spirits: The Possession of Winter Manor";
        let subtitle = "The Possession of Winter Manor";
        assert_eq!(
            lookup_queries(title, Some(2026)),
            [title, punctuated, subtitle]
        );
        assert_eq!(
            lookup_queries(punctuated, Some(2026)),
            [punctuated, title, subtitle]
        );
        assert_eq!(
            lookup_queries("The Lantern", Some(2026)),
            ["The Lantern", "Lantern"]
        );
        for name in [title, punctuated, "The Lantern"] {
            assert_eq!(lookup_titles(name), [name]);
            assert_eq!(lookup_queries(name, None), [name]);
        }
        for name in ["The 1917", "The II", "Spirits The End"] {
            assert_eq!(lookup_queries(name, Some(2026)), [name]);
        }
        let bilingual = format!("Зимний дом {title}");
        assert_eq!(
            lookup_queries(&bilingual, Some(2026)),
            [title, "Зимний дом", punctuated]
        );
    }

    #[test]
    fn part_numbers_are_equivalent_only_in_context() {
        use super::super::names::same_title;

        assert!(same_title("Лунный луч. Часть II", "Лунный луч — часть 2"));
        assert!(same_title("Star Port: Part-II", "Star Port Part 2"));
        assert!(same_title(
            "Snow Trail III Chapter VII",
            "Snow Trail III Chapter 7"
        ));
        assert!(!same_title("Лунный луч II", "Лунный луч 2"));
        assert!(!same_title("I Remember", "1 Remember"));
        assert!(!same_title("Snow Trail Part II", "Snow Trail Part I"));
        assert!(!same_title("Star Port Chapter II", "Star Port Part 2"));
    }
}
