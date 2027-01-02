use std::path::Path;

fn digits(text: &str, max_len: usize) -> bool {
    !text.is_empty() && text.len() <= max_len && text.bytes().all(|n| n.is_ascii_digit())
}

fn episode(word: &str) -> bool {
    if let Some((season, number)) = word.split_once(['x', 'х'])
        && digits(season, 2)
        && digits(number, 3)
    {
        return true;
    }
    // Some releases join the show title directly to S01E02.
    if let Some((_, rest)) = word.rsplit_once('s')
        && let Some((season, number)) = rest.split_once('e')
        && digits(season, 2)
        && digits(number.split('e').next().unwrap_or(""), 3)
    {
        return true;
    }
    ["s", "e", "season", "сезон", "ep", "серия", "episode"]
        .iter()
        .any(|prefix| word.strip_prefix(prefix).is_some_and(|n| digits(n, 3)))
}

fn excluded(name: &str) -> bool {
    const SKIP: &[&str] = &[
        "sample",
        "samples",
        "trailer",
        "trailers",
        "teaser",
        "трейлер",
        "трейлеры",
        "тизер",
        "сэмпл",
        "семпл",
        "образец",
        "crdownload",
        "partial",
        "tmp",
        "unfinished",
    ];
    let mut previous_number = false;
    let mut words = name
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .peekable();
    while let Some(word) = words.next() {
        if SKIP.contains(&word)
            || episode(word)
            || (previous_number && matches!(word, "сезон" | "серия"))
            || (matches!(word, "season" | "сезон" | "episode" | "ep" | "серия")
                && words.peek().is_some_and(|next| digits(next, 3)))
        {
            return true;
        }
        previous_number = digits(word, 3);
    }
    false
}

pub(super) fn feature(stem: &str) -> bool {
    let name = stem.to_lowercase();
    !name.starts_with(['.', '~'])
        && !name.ends_with(".part")
        && !excluded(&name)
        && name.chars().any(char::is_alphanumeric)
}

pub(super) fn skip_folder(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
        return false;
    };
    let name = name.to_lowercase();
    matches!(
        name.as_str(),
        "$recycle.bin"
            | "system volume information"
            | ".git"
            | "extras"
            | "bonus"
            | "featurettes"
            | "дополнения"
    ) || excluded(&name)
}

fn quality_words(word: &str, next: &str) -> usize {
    const TAGS: &[&str] = &[
        "480p",
        "576p",
        "720p",
        "1080p",
        "1080i",
        "1440p",
        "2160p",
        "4k",
        "uhd",
        "hdr",
        "hdr10",
        "bluray",
        "blu-ray",
        "bdremux",
        "remux",
        "bdrip",
        "brrip",
        "hdtv",
        "hdtvrip",
        "hdrip",
        "dvdrip",
        "web-dl",
        "webdl",
        "webrip",
        "web-dlrip",
        "xvid",
        "x264",
        "x265",
        "h264",
        "h265",
        "hevc",
        "av1",
    ];
    if TAGS.contains(&word) {
        1
    } else if matches!(
        (word, next),
        ("web", "dl" | "rip") | ("blu", "ray") | ("h", "264" | "265")
    ) {
        2
    } else {
        0
    }
}

pub(super) fn release_mark(word: &str, next: &str) -> bool {
    quality_words(word, next) != 0
        || matches!(
            word,
            "dts" | "ac3" | "aac" | "truehd" | "rus" | "eng" | "dual" | "multi" | "repack"
        )
        || matches!(
            word.split(['-', ':', '=']).next(),
            Some("tmdb" | "imdb" | "kinopoisk")
        )
        || word
            .strip_prefix("tt")
            .is_some_and(|n| n.len() >= 7 && digits(n, 10))
}

// A date can follow a block of quality tags. Do not search arbitrary release
// metadata for four digits: IDs, bitrates and dimensions can all look like years.
fn year_after_quality(mut words: &[&str]) -> Option<i32> {
    while let Some(word) = words.first() {
        let token = |i: usize| {
            words
                .get(i)
                .map_or_else(String::new, |s| s.to_ascii_lowercase())
        };
        let next = token(1);
        let count = quality_words(&word.to_ascii_lowercase(), &next);
        if count == 0 {
            if !digits(word, 4) || !next.is_empty() && !release_mark(&next, &token(2)) {
                return None;
            }
            return word.parse().ok().filter(|n| (1888..=2099).contains(n));
        }
        words = &words[count..];
    }
    None
}

// Keep years at the beginning of a title: 1917.2019 and 2001.A.Space.Odyssey.1968.
// Only a candidate following a name can denote the release date.
fn parse(name: &str) -> (String, Option<i32>) {
    let name = name.trim();
    let name = name
        .strip_prefix('[')
        .and_then(|s| s.split_once(']'))
        .map(|(_, rest)| rest.trim_matches([' ', '.', '_', '-']))
        .filter(|s| !s.is_empty())
        .unwrap_or(name);
    let clean = name.replace(['.', '_', '[', ']', '(', ')', '{', '}', '–', '—'], " ");
    let mut words: Vec<_> = clean.split_whitespace().filter(|w| *w != "-").collect();
    let mut year = None;
    let mut prefix = "";
    let mut end = words.len();
    for (index, word) in words.iter().enumerate() {
        let next = words.get(index + 1).copied().unwrap_or_default();
        if index > 0 && release_mark(&word.to_ascii_lowercase(), &next.to_ascii_lowercase()) {
            end = end.min(index);
            if (year.is_none() || end + 1 < index)
                && let Some(value) = year_after_quality(&words[index..])
            {
                // Numeric words within the title stay in the title.
                year = Some(value);
                end = index;
                prefix = "";
            }
            break;
        }
        let Some((before, tail)) = word.split_at_checked(word.len().saturating_sub(4)) else {
            continue;
        };
        if !digits(tail, 4)
            || (index == 0 && before.is_empty())
            || before.ends_with(|c: char| c.is_ascii_digit())
        {
            continue;
        }
        if let Ok(value @ 1888..=2099) = tail.parse::<i32>() {
            year = Some(value);
            prefix = before.trim_end_matches('-');
            end = index;
        }
    }
    words.truncate(end);
    if !prefix.is_empty() {
        words.push(prefix);
    }
    if words.is_empty() {
        return (name.to_owned(), None);
    }
    (words.join(" "), year)
}

pub(super) fn title_year(path: &Path) -> (String, Option<i32>) {
    let (title, year) = parse(
        path.file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default(),
    );
    let generic = matches!(
        title.to_lowercase().as_str(),
        "movie" | "video" | "film" | "фильм" | "видео" | "file" | "cd1" | "cd2" | "part1" | "part2"
    ) || (title.starts_with('0') && digits(&title, 3));
    if year.is_none()
        && let Some(parent) = path
            .parent()
            .and_then(Path::file_name)
            .and_then(|s| s.to_str())
    {
        let (folder, folder_year) = parse(parent);
        let library = matches!(
            folder.to_lowercase().as_str(),
            "movies"
                | "films"
                | "downloads"
                | "video"
                | "videos"
                | "media"
                | "торренты"
                | "фильмы"
                | "загрузки"
                | "видео"
                | "кино"
        );
        if !library && (generic || same_title(&title, &folder)) {
            return (if generic { folder } else { title }, folder_year);
        }
    }
    (title, year)
}

pub(super) fn part(word: &str) -> bool {
    matches!(
        word.trim_end_matches(['.', ':']).to_lowercase().as_str(),
        "часть" | "глава" | "том" | "part" | "chapter" | "vol" | "volume"
    )
}

pub(super) fn number(word: &str) -> Option<u32> {
    let word = word.trim_end_matches(['.', ':']);
    if word.bytes().all(|c| c.is_ascii_digit()) {
        return word.parse().ok();
    }
    ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X"]
        .iter()
        .position(|n| n.eq_ignore_ascii_case(word))
        .map(|n| n as u32 + 1)
}

// Roman numerals are part numbers only next to a label. For instance, "I"
// can also be the first word of an English title and "X" can be the title.
fn words(title: &str) -> impl Iterator<Item = (&str, Option<u32>)> {
    let mut after_label = false;
    title
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(move |word| {
            let value = after_label.then(|| number(word)).flatten();
            after_label = part(word);
            (word, value)
        })
}

pub(in super::super) fn part_numbers(title: &str) -> impl Iterator<Item = u32> {
    words(title).filter_map(|(_, number)| number)
}

pub(in super::super) fn normalize(title: &str) -> String {
    let mut out = String::new();
    let lower = title.to_lowercase().replace('ё', "е");
    for (word, number) in words(&lower) {
        if !out.is_empty() {
            out.push(' ');
        }
        match number {
            Some(n) => out.push_str(&n.to_string()),
            None => out.push_str(word),
        }
    }
    out
}

/// Compare a single common transliteration only for sufficiently long,
/// all-Cyrillic names. Never rewrite a Latin filename for display or lookup.
fn translit(title: &str) -> Option<String> {
    const LATIN: [&str; 32] = [
        "a", "b", "v", "g", "d", "e", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p", "r", "s",
        "t", "u", "f", "kh", "ts", "ch", "sh", "sch", "", "y", "", "e", "yu", "ya",
    ];
    let mut result = String::new();
    let mut letters = 0;
    for c in title.chars() {
        match c {
            'а'..='я' => {
                letters += 1;
                result.push_str(LATIN[c as usize - 'а' as usize]);
            }
            ' ' | '0'..='9' => result.push(c),
            _ => return None,
        }
    }
    (letters >= 6).then_some(result)
}

pub(in super::super) fn same_title(left: &str, right: &str) -> bool {
    let a = normalize(left);
    let b = normalize(right);
    !a.is_empty()
        && !b.is_empty()
        && (a == b || translit(&a).as_ref() == Some(&b) || translit(&b).as_ref() == Some(&a))
}
