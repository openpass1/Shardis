//! Localize display fields without rewriting stored provider data.
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    sync::LazyLock,
};

use slint::ModelRc;

use crate::{
    LibraryRating,
    library::{Movie, Rating, RatingSource},
    view,
};

pub(super) fn ratings(movie: &Movie, english: bool) -> ModelRc<LibraryRating> {
    view::model(movie.ratings.iter().map(|r| rating(r, english)).collect())
}

fn rating(rating: &Rating, english: bool) -> LibraryRating {
    let source = match rating.source {
        RatingSource::Kinopoisk if english => "Kinopoisk",
        RatingSource::Kinopoisk => "Кинопоиск",
        RatingSource::Imdb => "IMDb",
        RatingSource::Tmdb => "TMDB",
        RatingSource::Nfo => "NFO",
    };
    let decimal = if english { '.' } else { ',' };
    let score = rating.tenths;
    LibraryRating {
        source: source.into(),
        value: format!("{}{decimal}{}", score / 10, score % 10).into(),
        votes: rating
            .votes
            .map(|n| vote_count(n, english).into())
            .unwrap_or_default(),
    }
}

fn vote_count(votes: u64, english: bool) -> String {
    let mut count = votes.to_string();
    let mut pos = count.len();
    while pos > 3 {
        pos -= 3;
        count.insert(pos, if english { ',' } else { '\u{202f}' });
    }
    let unit = match (english, votes % 100, votes % 10) {
        (true, _, _) if votes == 1 => "vote",
        (true, _, _) => "votes",
        (_, 11..=14, _) => "голосов",
        (_, _, 1) => "голос",
        (_, _, 2..=4) => "голоса",
        _ => "голосов",
    };
    format!("{count} {unit}")
}

// Old entries contain plain provider names in either language. Match only
// complete names and documented aliases. A similar spelling is not an ID.
pub(super) fn countries(movie: &Movie, english: bool) -> String {
    let mut seen = HashSet::new();
    let mut names = Vec::new();
    for country in &movie.countries {
        let name = country.trim();
        if name.is_empty() {
            continue;
        }
        let key = name.to_lowercase();
        if let Some(&(code, _, ru, en)) = COUNTRIES.get(&key).copied() {
            if seen.insert(Cow::Borrowed(code)) {
                names.push(if english { en } else { ru });
            }
        } else if seen.insert(Cow::Owned(key)) {
            names.push(name);
        }
    }
    names.join(", ")
}

// ISO 3166 alpha-2, alpha-3 and short display names. Keep historic film
// production countries as separate entries even when the borders changed.
type Country = (&'static str, &'static str, &'static str, &'static str);
static COUNTRIES: LazyLock<HashMap<String, &'static Country>> = LazyLock::new(|| {
    let mut names = HashMap::new();
    for country in COUNTRY_NAMES {
        let (code, alpha3, ru, en) = *country;
        for name in [code, alpha3, ru, en] {
            names.insert(name.to_lowercase(), country);
        }
    }
    for &(code, aliases) in COUNTRY_ALIASES {
        let country = names[&code.to_lowercase()];
        for name in aliases {
            names.insert(name.to_lowercase(), country);
        }
    }
    names
});

const COUNTRY_ALIASES: &[(&str, &[&str])] = &[
    (
        "US",
        &[
            "United States of America",
            "Соединённые Штаты Америки",
            "Соединенные Штаты Америки",
            "U.S.A.",
            "U.S.",
        ],
    ),
    (
        "GB",
        &[
            "UK",
            "Great Britain",
            "United Kingdom of Great Britain and Northern Ireland",
            "Соединённое Королевство",
            "Соединенное Королевство",
        ],
    ),
    ("RU", &["Russian Federation", "Российская Федерация", "РФ"]),
    (
        "SU",
        &[
            "USSR",
            "Union of Soviet Socialist Republics",
            "Советский Союз",
        ],
    ),
    (
        "KR",
        &[
            "Корея Южная",
            "Республика Корея",
            "Korea, Republic of",
            "Republic of Korea",
        ],
    ),
    (
        "KP",
        &[
            "Корея Северная",
            "КНДР",
            "Korea, Democratic People's Republic of",
        ],
    ),
    ("CZ", &["Czech Republic", "Чешская Республика"]),
    ("DE", &["Federal Republic of Germany"]),
    ("DD", &["Германия (ГДР)", "German Democratic Republic"]),
    ("XW", &["Германия (ФРГ)"]),
    ("CN", &["КНР", "People's Republic of China"]),
    ("TW", &["Taiwan, Province of China"]),
    ("TR", &["Türkiye"]),
    ("VN", &["Viet Nam"]),
    ("BY", &["Белоруссия"]),
    ("MD", &["Молдавия", "Moldova, Republic of"]),
    (
        "MK",
        &["Македония", "Macedonia, the Former Yugoslav Republic of"],
    ),
    ("KG", &["Киргизия"]),
    ("NL", &["Голландия", "The Netherlands"]),
    ("ZA", &["Южно-Африканская Республика", "Южная Африка"]),
    (
        "CD",
        &[
            "Демократическая Республика Конго",
            "Конго (ДРК)",
            "Congo, the Democratic Republic of the",
            "DR Congo",
        ],
    ),
    ("CG", &["Конго (Республика)", "Congo-Brazzaville"]),
    ("CI", &["Ivory Coast", "Côte d'Ivoire", "Кот-д'Ивуар"]),
    ("BH", &["Kingdom of Bahrain"]),
    ("BN", &["Brunei Darussalam"]),
    ("BO", &["Bolivia, Plurinational State of"]),
    ("CV", &["Cape Verde"]),
    (
        "IR",
        &["Iran, Islamic Republic of", "Islamic Republic of Iran"],
    ),
    ("LA", &["Lao People's Democratic Republic"]),
    ("MO", &["Macau"]),
    ("PS", &["Palestine, State of", "Palestinian Territory"]),
    ("SY", &["Syrian Arab Republic"]),
    ("SZ", &["Swaziland", "Свазиленд"]),
    ("TZ", &["Tanzania, United Republic of"]),
    ("VA", &["Holy See", "Holy See (Vatican City State)"]),
    ("VE", &["Venezuela, Bolivarian Republic of"]),
    (
        "AE",
        &[
            "Объединённые Арабские Эмираты",
            "Объединенные Арабские Эмираты",
            "UAE",
        ],
    ),
];

const COUNTRY_NAMES: &[Country] = &[
    ("AD", "AND", "Андорра", "Andorra"),
    ("AE", "ARE", "ОАЭ", "United Arab Emirates"),
    ("AF", "AFG", "Афганистан", "Afghanistan"),
    ("AG", "ATG", "Антигуа и Барбуда", "Antigua and Barbuda"),
    ("AI", "AIA", "Ангилья", "Anguilla"),
    ("AL", "ALB", "Албания", "Albania"),
    ("AM", "ARM", "Армения", "Armenia"),
    ("AO", "AGO", "Ангола", "Angola"),
    ("AQ", "ATA", "Антарктида", "Antarctica"),
    ("AR", "ARG", "Аргентина", "Argentina"),
    ("AS", "ASM", "Американское Самоа", "American Samoa"),
    ("AT", "AUT", "Австрия", "Austria"),
    ("AU", "AUS", "Австралия", "Australia"),
    ("AW", "ABW", "Аруба", "Aruba"),
    ("AX", "ALA", "Аландские острова", "Åland Islands"),
    ("AZ", "AZE", "Азербайджан", "Azerbaijan"),
    (
        "BA",
        "BIH",
        "Босния и Герцеговина",
        "Bosnia and Herzegovina",
    ),
    ("BB", "BRB", "Барбадос", "Barbados"),
    ("BD", "BGD", "Бангладеш", "Bangladesh"),
    ("BE", "BEL", "Бельгия", "Belgium"),
    ("BF", "BFA", "Буркина-Фасо", "Burkina Faso"),
    ("BG", "BGR", "Болгария", "Bulgaria"),
    ("BH", "BHR", "Бахрейн", "Bahrain"),
    ("BI", "BDI", "Бурунди", "Burundi"),
    ("BJ", "BEN", "Бенин", "Benin"),
    ("BL", "BLM", "Сен-Бартелеми", "Saint Barthélemy"),
    ("BM", "BMU", "Бермуды", "Bermuda"),
    ("BN", "BRN", "Бруней", "Brunei"),
    ("BO", "BOL", "Боливия", "Bolivia"),
    ("BQ", "BES", "Карибские Нидерланды", "Caribbean Netherlands"),
    ("BR", "BRA", "Бразилия", "Brazil"),
    ("BS", "BHS", "Багамы", "Bahamas"),
    ("BT", "BTN", "Бутан", "Bhutan"),
    ("BV", "BVT", "Остров Буве", "Bouvet Island"),
    ("BW", "BWA", "Ботсвана", "Botswana"),
    ("BY", "BLR", "Беларусь", "Belarus"),
    ("BZ", "BLZ", "Белиз", "Belize"),
    ("CA", "CAN", "Канада", "Canada"),
    ("CC", "CCK", "Кокосовые острова", "Cocos Islands"),
    ("CD", "COD", "ДР Конго", "Democratic Republic of the Congo"),
    ("CF", "CAF", "ЦАР", "Central African Republic"),
    ("CG", "COG", "Республика Конго", "Republic of the Congo"),
    ("CH", "CHE", "Швейцария", "Switzerland"),
    ("CI", "CIV", "Кот-д’Ивуар", "Côte d’Ivoire"),
    ("CK", "COK", "Острова Кука", "Cook Islands"),
    ("CL", "CHL", "Чили", "Chile"),
    ("CM", "CMR", "Камерун", "Cameroon"),
    ("CN", "CHN", "Китай", "China"),
    ("CO", "COL", "Колумбия", "Colombia"),
    ("CR", "CRI", "Коста-Рика", "Costa Rica"),
    ("CU", "CUB", "Куба", "Cuba"),
    ("CV", "CPV", "Кабо-Верде", "Cabo Verde"),
    ("CW", "CUW", "Кюрасао", "Curaçao"),
    ("CX", "CXR", "Остров Рождества", "Christmas Island"),
    ("CY", "CYP", "Кипр", "Cyprus"),
    ("CZ", "CZE", "Чехия", "Czechia"),
    ("DE", "DEU", "Германия", "Germany"),
    ("DJ", "DJI", "Джибути", "Djibouti"),
    ("DK", "DNK", "Дания", "Denmark"),
    ("DM", "DMA", "Доминика", "Dominica"),
    (
        "DO",
        "DOM",
        "Доминиканская Республика",
        "Dominican Republic",
    ),
    ("DZ", "DZA", "Алжир", "Algeria"),
    ("EC", "ECU", "Эквадор", "Ecuador"),
    ("EE", "EST", "Эстония", "Estonia"),
    ("EG", "EGY", "Египет", "Egypt"),
    ("EH", "ESH", "Западная Сахара", "Western Sahara"),
    ("ER", "ERI", "Эритрея", "Eritrea"),
    ("ES", "ESP", "Испания", "Spain"),
    ("ET", "ETH", "Эфиопия", "Ethiopia"),
    ("FI", "FIN", "Финляндия", "Finland"),
    ("FJ", "FJI", "Фиджи", "Fiji"),
    ("FK", "FLK", "Фолклендские острова", "Falkland Islands"),
    ("FM", "FSM", "Микронезия", "Micronesia"),
    ("FO", "FRO", "Фарерские острова", "Faroe Islands"),
    ("FR", "FRA", "Франция", "France"),
    ("GA", "GAB", "Габон", "Gabon"),
    ("GB", "GBR", "Великобритания", "United Kingdom"),
    ("GD", "GRD", "Гренада", "Grenada"),
    ("GE", "GEO", "Грузия", "Georgia"),
    ("GF", "GUF", "Французская Гвиана", "French Guiana"),
    ("GG", "GGY", "Гернси", "Guernsey"),
    ("GH", "GHA", "Гана", "Ghana"),
    ("GI", "GIB", "Гибралтар", "Gibraltar"),
    ("GL", "GRL", "Гренландия", "Greenland"),
    ("GM", "GMB", "Гамбия", "Gambia"),
    ("GN", "GIN", "Гвинея", "Guinea"),
    ("GP", "GLP", "Гваделупа", "Guadeloupe"),
    ("GQ", "GNQ", "Экваториальная Гвинея", "Equatorial Guinea"),
    ("GR", "GRC", "Греция", "Greece"),
    (
        "GS",
        "SGS",
        "Южная Георгия и Южные Сандвичевы острова",
        "South Georgia and the South Sandwich Islands",
    ),
    ("GT", "GTM", "Гватемала", "Guatemala"),
    ("GU", "GUM", "Гуам", "Guam"),
    ("GW", "GNB", "Гвинея-Бисау", "Guinea-Bissau"),
    ("GY", "GUY", "Гайана", "Guyana"),
    ("HK", "HKG", "Гонконг", "Hong Kong"),
    (
        "HM",
        "HMD",
        "Остров Херд и острова Макдональд",
        "Heard Island and McDonald Islands",
    ),
    ("HN", "HND", "Гондурас", "Honduras"),
    ("HR", "HRV", "Хорватия", "Croatia"),
    ("HT", "HTI", "Гаити", "Haiti"),
    ("HU", "HUN", "Венгрия", "Hungary"),
    ("ID", "IDN", "Индонезия", "Indonesia"),
    ("IE", "IRL", "Ирландия", "Ireland"),
    ("IL", "ISR", "Израиль", "Israel"),
    ("IM", "IMN", "Остров Мэн", "Isle of Man"),
    ("IN", "IND", "Индия", "India"),
    (
        "IO",
        "IOT",
        "Британская территория в Индийском океане",
        "British Indian Ocean Territory",
    ),
    ("IQ", "IRQ", "Ирак", "Iraq"),
    ("IR", "IRN", "Иран", "Iran"),
    ("IS", "ISL", "Исландия", "Iceland"),
    ("IT", "ITA", "Италия", "Italy"),
    ("JE", "JEY", "Джерси", "Jersey"),
    ("JM", "JAM", "Ямайка", "Jamaica"),
    ("JO", "JOR", "Иордания", "Jordan"),
    ("JP", "JPN", "Япония", "Japan"),
    ("KE", "KEN", "Кения", "Kenya"),
    ("KG", "KGZ", "Кыргызстан", "Kyrgyzstan"),
    ("KH", "KHM", "Камбоджа", "Cambodia"),
    ("KI", "KIR", "Кирибати", "Kiribati"),
    ("KM", "COM", "Коморы", "Comoros"),
    ("KN", "KNA", "Сент-Китс и Невис", "Saint Kitts and Nevis"),
    ("KP", "PRK", "Северная Корея", "North Korea"),
    ("KR", "KOR", "Южная Корея", "South Korea"),
    ("KW", "KWT", "Кувейт", "Kuwait"),
    ("KY", "CYM", "Каймановы острова", "Cayman Islands"),
    ("KZ", "KAZ", "Казахстан", "Kazakhstan"),
    ("LA", "LAO", "Лаос", "Laos"),
    ("LB", "LBN", "Ливан", "Lebanon"),
    ("LC", "LCA", "Сент-Люсия", "Saint Lucia"),
    ("LI", "LIE", "Лихтенштейн", "Liechtenstein"),
    ("LK", "LKA", "Шри-Ланка", "Sri Lanka"),
    ("LR", "LBR", "Либерия", "Liberia"),
    ("LS", "LSO", "Лесото", "Lesotho"),
    ("LT", "LTU", "Литва", "Lithuania"),
    ("LU", "LUX", "Люксембург", "Luxembourg"),
    ("LV", "LVA", "Латвия", "Latvia"),
    ("LY", "LBY", "Ливия", "Libya"),
    ("MA", "MAR", "Марокко", "Morocco"),
    ("MC", "MCO", "Монако", "Monaco"),
    ("MD", "MDA", "Молдова", "Moldova"),
    ("ME", "MNE", "Черногория", "Montenegro"),
    ("MF", "MAF", "Сен-Мартен", "Saint Martin"),
    ("MG", "MDG", "Мадагаскар", "Madagascar"),
    ("MH", "MHL", "Маршалловы острова", "Marshall Islands"),
    ("MK", "MKD", "Северная Македония", "North Macedonia"),
    ("ML", "MLI", "Мали", "Mali"),
    ("MM", "MMR", "Мьянма", "Myanmar"),
    ("MN", "MNG", "Монголия", "Mongolia"),
    ("MO", "MAC", "Макао", "Macao"),
    (
        "MP",
        "MNP",
        "Северные Марианские острова",
        "Northern Mariana Islands",
    ),
    ("MQ", "MTQ", "Мартиника", "Martinique"),
    ("MR", "MRT", "Мавритания", "Mauritania"),
    ("MS", "MSR", "Монтсеррат", "Montserrat"),
    ("MT", "MLT", "Мальта", "Malta"),
    ("MU", "MUS", "Маврикий", "Mauritius"),
    ("MV", "MDV", "Мальдивы", "Maldives"),
    ("MW", "MWI", "Малави", "Malawi"),
    ("MX", "MEX", "Мексика", "Mexico"),
    ("MY", "MYS", "Малайзия", "Malaysia"),
    ("MZ", "MOZ", "Мозамбик", "Mozambique"),
    ("NA", "NAM", "Намибия", "Namibia"),
    ("NC", "NCL", "Новая Каледония", "New Caledonia"),
    ("NE", "NER", "Нигер", "Niger"),
    ("NF", "NFK", "Остров Норфолк", "Norfolk Island"),
    ("NG", "NGA", "Нигерия", "Nigeria"),
    ("NI", "NIC", "Никарагуа", "Nicaragua"),
    ("NL", "NLD", "Нидерланды", "Netherlands"),
    ("NO", "NOR", "Норвегия", "Norway"),
    ("NP", "NPL", "Непал", "Nepal"),
    ("NR", "NRU", "Науру", "Nauru"),
    ("NU", "NIU", "Ниуэ", "Niue"),
    ("NZ", "NZL", "Новая Зеландия", "New Zealand"),
    ("OM", "OMN", "Оман", "Oman"),
    ("PA", "PAN", "Панама", "Panama"),
    ("PE", "PER", "Перу", "Peru"),
    ("PF", "PYF", "Французская Полинезия", "French Polynesia"),
    ("PG", "PNG", "Папуа — Новая Гвинея", "Papua New Guinea"),
    ("PH", "PHL", "Филиппины", "Philippines"),
    ("PK", "PAK", "Пакистан", "Pakistan"),
    ("PL", "POL", "Польша", "Poland"),
    (
        "PM",
        "SPM",
        "Сен-Пьер и Микелон",
        "Saint Pierre and Miquelon",
    ),
    ("PN", "PCN", "Острова Питкэрн", "Pitcairn Islands"),
    ("PR", "PRI", "Пуэрто-Рико", "Puerto Rico"),
    ("PS", "PSE", "Палестина", "Palestine"),
    ("PT", "PRT", "Португалия", "Portugal"),
    ("PW", "PLW", "Палау", "Palau"),
    ("PY", "PRY", "Парагвай", "Paraguay"),
    ("QA", "QAT", "Катар", "Qatar"),
    ("RE", "REU", "Реюньон", "Réunion"),
    ("RO", "ROU", "Румыния", "Romania"),
    ("RS", "SRB", "Сербия", "Serbia"),
    ("RU", "RUS", "Россия", "Russia"),
    ("RW", "RWA", "Руанда", "Rwanda"),
    ("SA", "SAU", "Саудовская Аравия", "Saudi Arabia"),
    ("SB", "SLB", "Соломоновы Острова", "Solomon Islands"),
    ("SC", "SYC", "Сейшелы", "Seychelles"),
    ("SD", "SDN", "Судан", "Sudan"),
    ("SE", "SWE", "Швеция", "Sweden"),
    ("SG", "SGP", "Сингапур", "Singapore"),
    ("SH", "SHN", "Остров Святой Елены", "Saint Helena"),
    ("SI", "SVN", "Словения", "Slovenia"),
    (
        "SJ",
        "SJM",
        "Шпицберген и Ян-Майен",
        "Svalbard and Jan Mayen",
    ),
    ("SK", "SVK", "Словакия", "Slovakia"),
    ("SL", "SLE", "Сьерра-Леоне", "Sierra Leone"),
    ("SM", "SMR", "Сан-Марино", "San Marino"),
    ("SN", "SEN", "Сенегал", "Senegal"),
    ("SO", "SOM", "Сомали", "Somalia"),
    ("SR", "SUR", "Суринам", "Suriname"),
    ("SS", "SSD", "Южный Судан", "South Sudan"),
    ("ST", "STP", "Сан-Томе и Принсипи", "São Tomé and Príncipe"),
    ("SV", "SLV", "Сальвадор", "El Salvador"),
    ("SX", "SXM", "Синт-Мартен", "Sint Maarten"),
    ("SY", "SYR", "Сирия", "Syria"),
    ("SZ", "SWZ", "Эсватини", "Eswatini"),
    ("TC", "TCA", "Теркс и Кайкос", "Turks and Caicos Islands"),
    ("TD", "TCD", "Чад", "Chad"),
    (
        "TF",
        "ATF",
        "Французские Южные территории",
        "French Southern Territories",
    ),
    ("TG", "TGO", "Того", "Togo"),
    ("TH", "THA", "Таиланд", "Thailand"),
    ("TJ", "TJK", "Таджикистан", "Tajikistan"),
    ("TK", "TKL", "Токелау", "Tokelau"),
    ("TL", "TLS", "Восточный Тимор", "Timor-Leste"),
    ("TM", "TKM", "Туркменистан", "Turkmenistan"),
    ("TN", "TUN", "Тунис", "Tunisia"),
    ("TO", "TON", "Тонга", "Tonga"),
    ("TR", "TUR", "Турция", "Turkey"),
    ("TT", "TTO", "Тринидад и Тобаго", "Trinidad and Tobago"),
    ("TV", "TUV", "Тувалу", "Tuvalu"),
    ("TW", "TWN", "Тайвань", "Taiwan"),
    ("TZ", "TZA", "Танзания", "Tanzania"),
    ("UA", "UKR", "Украина", "Ukraine"),
    ("UG", "UGA", "Уганда", "Uganda"),
    (
        "UM",
        "UMI",
        "Внешние малые острова США",
        "United States Minor Outlying Islands",
    ),
    ("US", "USA", "США", "United States"),
    ("UY", "URY", "Уругвай", "Uruguay"),
    ("UZ", "UZB", "Узбекистан", "Uzbekistan"),
    ("VA", "VAT", "Ватикан", "Vatican City"),
    (
        "VC",
        "VCT",
        "Сент-Винсент и Гренадины",
        "Saint Vincent and the Grenadines",
    ),
    ("VE", "VEN", "Венесуэла", "Venezuela"),
    (
        "VG",
        "VGB",
        "Британские Виргинские острова",
        "British Virgin Islands",
    ),
    (
        "VI",
        "VIR",
        "Американские Виргинские острова",
        "U.S. Virgin Islands",
    ),
    ("VN", "VNM", "Вьетнам", "Vietnam"),
    ("VU", "VUT", "Вануату", "Vanuatu"),
    ("WF", "WLF", "Уоллис и Футуна", "Wallis and Futuna"),
    ("WS", "WSM", "Самоа", "Samoa"),
    ("YE", "YEM", "Йемен", "Yemen"),
    ("YT", "MYT", "Майотта", "Mayotte"),
    ("ZA", "ZAF", "ЮАР", "South Africa"),
    ("ZM", "ZMB", "Замбия", "Zambia"),
    ("ZW", "ZWE", "Зимбабве", "Zimbabwe"),
    // Historic and provider-specific entries. Use extended identifiers for
    // ambiguous retired codes (CS), and keep the two German states separate.
    ("SU", "SUN", "СССР", "Soviet Union"),
    ("DD", "DDR", "ГДР", "East Germany"),
    ("XW", "FRG", "ФРГ", "West Germany"),
    ("CSHH", "CSK", "Чехословакия", "Czechoslovakia"),
    (
        "CSXX",
        "SCG",
        "Сербия и Черногория",
        "Serbia and Montenegro",
    ),
    ("YU", "YUG", "Югославия", "Yugoslavia"),
    ("XK", "XKX", "Косово", "Kosovo"),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ratings_keep_source_value_and_votes_separate_in_both_languages() {
        let score = Rating::new(RatingSource::Kinopoisk, 7.8, Some(12_343)).unwrap();
        let ru = rating(&score, false);
        assert_eq!(ru.source, "Кинопоиск");
        assert_eq!(ru.value, "7,8");
        assert_eq!(ru.votes, "12\u{202f}343 голоса");
        let en = rating(&score, true);
        assert_eq!(en.source, "Kinopoisk");
        assert_eq!(en.value, "7.8");
        assert_eq!(en.votes, "12,343 votes");
        let nfo = rating(&Rating::new(RatingSource::Nfo, 10., None).unwrap(), false);
        assert_eq!(nfo.source, "NFO");
        assert_eq!(nfo.value, "10,0");
        assert!(nfo.votes.is_empty());
        assert_eq!(vote_count(1, true), "1 vote");
        assert_eq!(vote_count(1_234_567, true), "1,234,567 votes");
        for (n, expected) in [
            (1, "голос"),
            (11, "голосов"),
            (14, "голосов"),
            (21, "голос"),
            (102, "голоса"),
        ] {
            assert_eq!(vote_count(n, false), format!("{n} {expected}"));
        }
    }

    #[test]
    fn old_names_and_new_country_codes_keep_first_seen_order_across_locales() {
        let movie = Movie {
            countries: [
                "Канада",
                "United States of America",
                "Норвегия",
                "CAN",
                "США",
                "Norway",
                " Canada ",
                "us",
                "NO",
                "",
                "USSR",
                "Россия",
                "SU",
                "Unknown",
                "unknown",
                "Unknown 2",
            ]
            .map(str::to_owned)
            .into(),
            ..Default::default()
        };
        assert_eq!(
            countries(&movie, false),
            "Канада, США, Норвегия, СССР, Россия, Unknown, Unknown 2"
        );
        assert_eq!(
            countries(&movie, true),
            "Canada, United States, Norway, Soviet Union, Russia, Unknown, Unknown 2"
        );
    }

    #[test]
    fn country_aliases_never_override_other_codes_or_names() {
        for country in COUNTRY_NAMES {
            let (code, alpha3, ru, en) = *country;
            for name in [code, alpha3, ru, en] {
                assert_eq!(COUNTRIES[&name.to_lowercase()], country, "{name}");
            }
        }
        for &(code, aliases) in COUNTRY_ALIASES {
            for alias in aliases {
                assert_eq!(COUNTRIES[&alias.to_lowercase()].0, code, "{alias}");
            }
        }
    }
}
