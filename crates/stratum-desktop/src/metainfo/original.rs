//! Offline comparison never renders a raw tracker URL. A site's personal
//! announce endpoint may change without changing the info dictionary.
use super::*;

impl Preview {
    /// Parse the profile's metainfo in memory. Never resolve a magnet,
    /// contact a tracker or borrow the other client's completion flags.
    pub fn import_original(bytes: Vec<u8>) -> Result<Self> {
        let preview = shardis_preview(bytes, Vec::new(), None)?;
        ensure!(
            !preview.meta.is_v2() && preview.hybrid_btih.is_none(),
            crate::i18n::text("Для импорта нужен .torrent v1")
        );
        Ok(preview)
    }

    pub fn open_original(path: &Path) -> Result<Self> {
        let preview = inspect_shardis_file(path)?;
        ensure!(
            preview.hybrid_btih.is_none() && !(preview.meta.is_v2() && preview.meta.private),
            crate::i18n::text("Выберите .torrent v1 или публичный v2 без гибридной разметки")
        );
        Ok(preview)
    }

    pub fn differences(&self, reference: &Self) -> Result<String> {
        if self.bytes == reference.bytes {
            return Ok(crate::i18n::text("Оба файла .torrent совпадают побайтно.").into());
        }
        let a = parse_offline(&self.bytes, Admission::New)?;
        let b = parse_offline(&reference.bytes, Admission::New)?;
        let mut fields = Vec::new();
        if self.meta.key != reference.meta.key {
            fields.push(crate::i18n::text("хеш info"));
        }
        if self.meta.name != reference.meta.name {
            fields.push(crate::i18n::text("корневое имя"));
        }
        if self.meta.private != reference.meta.private {
            fields.push(crate::i18n::text("приватность"));
        }
        if a.info.is_multi() != b.info.is_multi() || a.info.files() != b.info.files() {
            fields.push(crate::i18n::text("список файлов или размеры"));
        }
        if a.info.piece_size() != b.info.piece_size() {
            fields.push(crate::i18n::text("размер части"));
        }
        if a.trackers != b.trackers {
            fields.push(crate::i18n::text("адреса трекеров"));
        }
        if fields.is_empty() {
            fields.push(crate::i18n::text("прочие поля .torrent"));
        }
        let identity = if self.meta.key == reference.meta.key {
            crate::i18n::text("Хеш info совпадает.")
        } else {
            crate::i18n::text("Это другая раздача.")
        };
        Ok(crate::tr_format!(
            "{identity} Различия — {}.",
            "{identity} Differences — {}.",
            fields.join(", ")
        ))
    }
}
