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
            "Для импорта нужен .torrent v1"
        );
        Ok(preview)
    }

    pub fn open_original(path: &Path) -> Result<Self> {
        let preview = inspect_shardis_file(path)?;
        ensure!(
            !preview.meta.is_v2() && preview.hybrid_btih.is_none(),
            "Для раздачи оригиналов выберите .torrent v1"
        );
        Ok(preview)
    }

    pub fn differences(&self, reference: &Self) -> Result<String> {
        if self.bytes == reference.bytes {
            return Ok("Оба файла .torrent совпадают побайтно.".into());
        }
        let a = parse_offline(&self.bytes, Admission::New)?;
        let b = parse_offline(&reference.bytes, Admission::New)?;
        let mut fields = Vec::new();
        if self.meta.key != reference.meta.key {
            fields.push("хеш info");
        }
        if self.meta.name != reference.meta.name {
            fields.push("корневое имя");
        }
        if self.meta.private != reference.meta.private {
            fields.push("приватность");
        }
        if a.info.is_multi() != b.info.is_multi() || a.info.files() != b.info.files() {
            fields.push("список файлов или размеры");
        }
        if a.info.piece_size() != b.info.piece_size() {
            fields.push("размер части");
        }
        if a.trackers != b.trackers {
            fields.push("адреса трекеров");
        }
        if fields.is_empty() {
            fields.push("прочие поля .torrent");
        }
        let identity = if self.meta.key == reference.meta.key {
            "Хеш info совпадает."
        } else {
            "Это другая раздача."
        };
        Ok(format!("{identity} Различия — {}.", fields.join(", ")))
    }
}
