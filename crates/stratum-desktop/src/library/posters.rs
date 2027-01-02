//! Decode only bounded image responses off the UI thread. The UI gets local,
//! re-encoded previews and never interprets a remote path as a filename.
use std::{
    fs,
    io::{Cursor, Write},
    path::{Path, PathBuf},
};

use anyhow::{Result, ensure};
use image::{DynamicImage, ImageFormat, ImageReader, Limits, imageops::FilterType};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use crate::monitor::ordinary_path;

const GRID: (u32, u32) = (300, 450);
const DETAIL: (u32, u32) = (780, 1170);
const MIB: u64 = 1024 * 1024;

fn decode(bytes: &[u8]) -> Result<DynamicImage> {
    // A .jpg path can return PNG or WebP. Never enable other formats here
    // just because another consumer of the image crate supports them.
    ensure!(bytes.len() as u64 <= 5 * MIB, "Poster exceeds byte limit");
    let format = image::guess_format(bytes)?;
    ensure!(
        matches!(
            format,
            ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::WebP
        ),
        "Invalid poster format"
    );
    let mut reader = ImageReader::with_format(Cursor::new(bytes), format);
    let mut limits = Limits::default();
    limits.max_image_width = Some(2048);
    limits.max_image_height = Some(2048);
    limits.max_alloc = Some(32 * MIB);
    reader.limits(limits);
    let bitmap = reader.decode()?;
    ensure!(bitmap.width() > 0 && bitmap.height() > 0, "Empty poster");
    Ok(bitmap)
}

// An explicit provider check exercises the same decoder without caching
// the sample or adding it to the user's library.
pub(super) fn validate(bytes: &[u8]) -> Result<()> {
    decode(bytes).map(drop)
}

fn hashed(stem: &str) -> bool {
    stem.len() == 64 && stem.bytes().all(|b| b.is_ascii_hexdigit())
}

fn bounded_png(path: &Path, max_bytes: u64, bounds: (u32, u32)) -> Option<()> {
    if !ordinary_path(path, false) || path.metadata().ok()?.len() > max_bytes {
        return None;
    }
    let (w, h) = ImageReader::open(path).ok()?.into_dimensions().ok()?;
    ((1..=bounds.0).contains(&w) && (1..=bounds.1).contains(&h)).then_some(())
}

// Only the selected card needs this file. Older entries and small sources
// have just a grid preview, which the UI can always use as a fallback.
pub(super) fn detail_path(preview: &Path) -> Option<PathBuf> {
    let dir = preview.parent()?;
    if dir.file_name()? != "library-posters"
        || preview.extension()? != "png"
        || !hashed(preview.file_stem()?.to_str()?)
        || !ordinary_path(dir, true)
        || !ordinary_path(preview, false)
    {
        return None;
    }
    let path = preview.with_extension("large.png");
    bounded_png(&path, 4 * MIB, DETAIL)?;
    Some(path)
}

pub(super) struct Cache(PathBuf);

// Prepared on the CPU worker. Only the owner of the current card may
// commit these bytes after checking that the operation is still relevant.
pub(super) struct Prepared {
    preview: Vec<u8>,
    detail: Option<Vec<u8>>,
}

fn encode(image: &DynamicImage) -> Result<Vec<u8>> {
    let mut buffer = Cursor::new(Vec::new());
    image.write_to(&mut buffer, ImageFormat::Png)?;
    Ok(buffer.into_inner())
}

impl Cache {
    pub(super) fn new(profile: &Path) -> Self {
        Self(profile.join("library-posters"))
    }

    fn original_path(&self, url: &str) -> PathBuf {
        self.0
            .join(format!("{:x}.png", Sha256::digest(url.as_bytes())))
    }

    // Only network entries need a generation marker: local covers can be
    // identified by their paths/content and never trigger a download.
    fn path(&self, url: &str) -> PathBuf {
        if url.starts_with("https://") {
            self.original_path(&format!("poster-v2:{url}"))
        } else {
            self.original_path(url)
        }
    }

    pub(super) fn get(&self, url: &str) -> Option<PathBuf> {
        if !ordinary_path(&self.0, true) {
            return None;
        }
        let path = self.path(url);
        if bounded_png(&path, MIB, GRID).is_some() {
            return Some(path);
        }
        if !url.starts_with("https://") {
            return None;
        }
        let path = self.original_path(url);
        bounded_png(&path, MIB, GRID)?;
        Some(path)
    }

    // No .large.png is expected for genuinely small originals. Their v2
    // preview alone is enough to avoid repeated upgrades on manual scans.
    pub(super) fn legacy(&self, url: &str) -> bool {
        if !url.starts_with("https://") || !ordinary_path(&self.0, true) {
            return false;
        }
        // On a manual rescan most entries are already current. Check for
        // an old file first, avoiding a PNG open for every current poster.
        let old = self.original_path(url);
        bounded_png(&old, MIB, GRID).is_some()
            && bounded_png(&self.path(url), MIB, GRID).is_none()
            && detail_path(&old).is_none()
    }

    fn stage(&self, bytes: &[u8]) -> Result<NamedTempFile> {
        let mut file = NamedTempFile::new_in(&self.0)?;
        file.write_all(bytes)?;
        file.flush()?;
        Ok(file)
    }

    pub(super) fn put(&self, url: &str, bytes: &[u8]) -> Result<PathBuf> {
        self.put_prepared(url, Self::prepare(bytes)?)
    }

    pub(super) fn prepare(bytes: &[u8]) -> Result<Prepared> {
        // Keep 8-bit RGB posters (including JPEG) in their native layout.
        // This avoids allocating a full-size RGBA copy for each download.
        let bitmap = decode(bytes)?;
        let bitmap = if bitmap.color().has_alpha() {
            DynamicImage::ImageRgba8(bitmap.into_rgba8())
        } else {
            DynamicImage::ImageRgb8(bitmap.into_rgb8())
        };
        let bitmap = if bitmap.width() > DETAIL.0 || bitmap.height() > DETAIL.1 {
            bitmap.resize(DETAIL.0, DETAIL.1, FilterType::Lanczos3)
        } else {
            bitmap
        };
        if bitmap.width() > GRID.0 || bitmap.height() > GRID.1 {
            Ok(Prepared {
                preview: encode(&bitmap.thumbnail(GRID.0, GRID.1))?,
                detail: Some(encode(&bitmap)?),
            })
        } else {
            Ok(Prepared {
                preview: encode(&bitmap)?,
                detail: None,
            })
        }
    }

    pub(super) fn put_prepared(&self, url: &str, prepared: Prepared) -> Result<PathBuf> {
        if !self.0.exists() {
            fs::create_dir(&self.0)?;
        }
        ensure!(ordinary_path(&self.0, true), "Invalid poster directory");
        let path = self.path(url);
        let large = path.with_extension("large.png");
        let preview = self.stage(&prepared.preview)?;
        let detail = prepared
            .detail
            .as_deref()
            .map(|b| self.stage(b))
            .transpose()?;
        // A locked preview can make the final rename fail. Park the old
        // detail in this directory until the new pair is visible, including
        // refreshes from a smaller original that no longer needs a detail.
        let previous = if ordinary_path(&large, false) {
            let backup = NamedTempFile::new_in(&self.0)?.into_temp_path();
            fs::rename(&large, &backup)?;
            Some(backup)
        } else {
            None
        };
        let mut installed = false;
        let update = (|| -> Result<()> {
            if let Some(detail) = detail {
                detail.persist(&large)?;
                installed = true;
            }
            preview.persist(&path)?;
            Ok(())
        })();
        if let Err(error) = update {
            if let Some(backup) = previous {
                backup.persist(&large)?;
            } else if installed && ordinary_path(&large, false) {
                fs::remove_file(&large)?;
            }
            return Err(error);
        }
        // Keep the older preview until the replacement is visible. A locked
        // file may remain on disk, but get() always prefers the new version.
        if url.starts_with("https://") {
            let old = self.original_path(url);
            if old != path && bounded_png(&old, MIB, GRID).is_some() {
                if let Some(detail) = detail_path(&old) {
                    let _ = fs::remove_file(detail);
                }
                let _ = fs::remove_file(old);
            }
        }
        Ok(path)
    }

    // Keep only re-encoded images. Never persist the path the user
    // picked or derive a disk location from an online service's response.
    pub(super) fn import(&self, path: &Path) -> Result<String> {
        let bytes = super::sidecar::read_image(path)
            .ok_or_else(|| anyhow::anyhow!("Invalid local image"))?;
        let key = format!("user:{:x}", Sha256::digest(&bytes));
        self.put(&key, &bytes)?;
        Ok(key)
    }

    pub(super) fn clear(&self) -> Result<()> {
        if !ordinary_path(&self.0, true) {
            return Ok(());
        }
        for entry in fs::read_dir(&self.0)? {
            let path = entry?.path();
            if path.extension().is_some_and(|ext| ext == "png")
                && path
                    .file_stem()
                    .and_then(|v| v.to_str())
                    .is_some_and(|s| hashed(s.strip_suffix(".large").unwrap_or(s)))
                && ordinary_path(&path, false)
            {
                fs::remove_file(path)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_preview_installation_restores_the_original_detail() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::new(dir.path());
        let url = "https://example.invalid/blocked.jpg";
        let path = cache.path(url);
        fs::create_dir_all(&path)?;
        let detail = path.with_extension("large.png");
        let old = encode(&DynamicImage::new_rgb8(480, 720))?;
        for width in [160, 360] {
            let bytes = encode(&DynamicImage::new_rgb8(width, width * 3 / 2))?;
            assert!(cache.put(url, &bytes).is_err());
            assert!(!detail.exists());
            fs::write(&detail, &old)?;
            assert!(cache.put(url, &bytes).is_err());
            assert_eq!(fs::read(&detail)?, old);
            fs::remove_file(&detail)?;
        }
        assert!(path.is_dir());
        Ok(())
    }

    #[test]
    fn preparation_can_be_discarded_without_writing_or_overwriting_files() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::new(dir.path());
        let url = "https://example.invalid/deferred.jpg";
        let mut bytes = Cursor::new(Vec::new());
        image::RgbImage::new(360, 540).write_to(&mut bytes, ImageFormat::Jpeg)?;
        let prepared = Cache::prepare(bytes.get_ref())?;
        assert!(!cache.0.exists());
        let path = cache.put_prepared(url, prepared)?;
        let preview = fs::read(&path)?;
        let large = detail_path(&path).unwrap();
        let detail = fs::read(&large)?;
        let mut smaller = Cursor::new(Vec::new());
        image::RgbImage::new(160, 240).write_to(&mut smaller, ImageFormat::Png)?;
        drop(Cache::prepare(smaller.get_ref())?);
        assert!(Cache::prepare(b"broken").is_err());
        assert_eq!(fs::read(path)?, preview);
        assert_eq!(fs::read(large)?, detail);
        Ok(())
    }

    #[test]
    fn provider_probe_decodes_the_same_bounded_formats_as_the_cache() -> Result<()> {
        for format in [ImageFormat::Jpeg, ImageFormat::WebP, ImageFormat::Png] {
            let mut bytes = Cursor::new(Vec::new());
            image::RgbImage::new(32, 48).write_to(&mut bytes, format)?;
            validate(bytes.get_ref())?;
        }
        let mut bytes = Cursor::new(Vec::new());
        image::RgbImage::new(2049, 1).write_to(&mut bytes, ImageFormat::Png)?;
        assert!(validate(bytes.get_ref()).is_err());
        let mut bytes = Cursor::new(Vec::new());
        image::RgbImage::new(32, 48).write_to(&mut bytes, ImageFormat::Png)?;
        let mut data = bytes.into_inner();
        let idat = data.windows(4).position(|w| w == b"IDAT").unwrap();
        assert!(validate(&data[..idat + 4]).is_err());
        data.resize((5 * MIB + 1) as usize, 0);
        assert!(validate(&data).is_err());
        Ok(())
    }

    #[test]
    fn rgb_posters_stay_rgb_and_transparency_is_preserved_in_both_sizes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::new(dir.path());
        for (image, format) in [
            (DynamicImage::new_rgb8(360, 540), ImageFormat::Jpeg),
            (DynamicImage::new_rgba8(360, 540), ImageFormat::Png),
        ] {
            let mut bytes = Cursor::new(Vec::new());
            image.write_to(&mut bytes, format)?;
            let path = cache.put("local:1", bytes.get_ref())?;
            assert_eq!(image::open(&path)?.color(), image.color());
            assert_eq!(
                image::open(detail_path(&path).unwrap())?.color(),
                image.color()
            );
        }
        Ok(())
    }

    #[test]
    fn posters_use_image_bytes_instead_of_url_suffix() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::new(dir.path());
        let url = "https://example.invalid/1.jpg";
        for format in [ImageFormat::Png, ImageFormat::WebP] {
            let mut bytes = Cursor::new(Vec::new());
            image::RgbaImage::new(480, 720).write_to(&mut bytes, format)?;
            let path = cache.put(url, bytes.get_ref())?;
            assert_eq!(image::image_dimensions(&path)?, (300, 450));
            let detail = detail_path(&path).unwrap();
            assert_eq!(image::image_dimensions(&detail)?, (480, 720));
            assert_eq!(image::guess_format(&fs::read(path)?)?, ImageFormat::Png);
            cache.clear()?;
            assert!(!detail.exists());
        }
        let mut bytes = Cursor::new(Vec::new());
        image::RgbImage::new(2049, 1).write_to(&mut bytes, ImageFormat::Png)?;
        assert!(cache.put(url, bytes.get_ref()).is_err());
        assert!(cache.put(url, b"<svg></svg>").is_err());
        assert!(cache.get(url).is_none());
        Ok(())
    }

    #[test]
    fn card_respects_detail_limit_and_small_refresh_does_not_upscale() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::new(dir.path());
        let url = "https://example.invalid/large.jpg";
        let save = |w, h| -> Result<PathBuf> {
            let mut bytes = Cursor::new(Vec::new());
            image::RgbImage::new(w, h).write_to(&mut bytes, ImageFormat::Png)?;
            cache.put(url, bytes.get_ref())
        };
        let preview = save(800, 1200)?;
        let detail = detail_path(&preview).unwrap();
        assert_eq!(image::image_dimensions(&preview)?, GRID);
        assert_eq!(image::image_dimensions(&detail)?, DETAIL);
        assert_eq!(detail_path(&detail), None);
        assert_eq!(save(160, 240)?, preview);
        assert_eq!(image::image_dimensions(&preview)?, (160, 240));
        assert_eq!(detail_path(&preview), None);
        assert!(!detail.exists());
        Ok(())
    }

    #[test]
    fn network_preview_is_upgraded_once_even_when_the_new_original_is_small() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::new(dir.path());
        fs::create_dir(&cache.0)?;
        for (url, width, height, large) in [
            ("https://image.tmdb.org/t/p/w342/old.jpg", 160, 240, false),
            (
                "https://kinopoiskapiunofficial.tech/images/posters/kp_small/301.jpg",
                480,
                720,
                true,
            ),
        ] {
            let old = cache
                .0
                .join(format!("{:x}.png", Sha256::digest(url.as_bytes())));
            assert!(!cache.legacy(url));
            image::RgbImage::new(300, 450).save(&old)?;
            assert!(cache.legacy(url));
            assert!(cache.put(url, b"broken").is_err());
            assert_eq!(cache.get(url).as_ref(), Some(&old));
            assert!(cache.legacy(url));

            let mut bytes = Cursor::new(Vec::new());
            image::RgbImage::new(width, height).write_to(&mut bytes, ImageFormat::Jpeg)?;
            let current = cache.put(url, bytes.get_ref())?;
            assert_ne!(current, old);
            assert!(!old.exists());
            assert_eq!(detail_path(&current).is_some(), large);
            assert!(!cache.legacy(url));

            // An earlier installation may still have the v1 file open.
            image::RgbImage::new(300, 450).save(&old)?;
            let reopened = Cache::new(dir.path());
            assert_eq!(reopened.get(url).as_ref(), Some(&current));
            assert!(!reopened.legacy(url));
            reopened.clear()?;
            assert!(!current.exists() && !old.exists());
        }
        Ok(())
    }

    #[test]
    fn local_keys_keep_their_original_paths_and_are_never_legacy() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::new(dir.path());
        let mut bytes = Cursor::new(Vec::new());
        image::RgbImage::new(160, 240).write_to(&mut bytes, ImageFormat::Png)?;
        for key in ["local:123", "user:456"] {
            let path = cache.put(key, bytes.get_ref())?;
            assert_eq!(path, cache.original_path(key));
            assert_eq!(cache.get(key).as_ref(), Some(&path));
            assert!(!cache.legacy(key));
        }
        Ok(())
    }

    #[test]
    fn old_preview_survives_invalid_or_oversized_detail() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::new(dir.path());
        let url = "https://image.tmdb.org/t/p/w342/old.jpg";
        fs::create_dir(&cache.0)?;
        let preview = cache.original_path(url);
        image::RgbImage::new(300, 450).save(&preview)?;
        let detail = preview.with_extension("large.png");
        assert_eq!(detail_path(&preview), None);
        fs::write(&detail, "invalid")?;
        assert_eq!(detail_path(&preview), None);
        image::RgbImage::new(781, 10).save(&detail)?;
        assert_eq!(detail_path(&preview), None);
        assert_eq!(cache.get(url).as_ref(), Some(&preview));
        fs::write(cache.0.join("other.large.png"), "keep")?;
        cache.clear()?;
        assert!(cache.0.join("other.large.png").is_file());
        assert!(!preview.exists() && !detail.exists());
        Ok(())
    }

    #[test]
    fn thumbnails_are_bounded_and_clear_leaves_other_files() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::new(dir.path());
        let url = "https://example.invalid/../../outside.png";
        assert!(cache.put(url, b"invalid image").is_err());
        let mut data = Cursor::new(Vec::new());
        image::RgbImage::new(500, 750).write_to(&mut data, ImageFormat::Jpeg)?;
        let saved = cache.put(url, data.get_ref())?;
        assert_eq!(saved.parent(), Some(cache.0.as_path()));
        assert_eq!(cache.get(url), Some(saved.clone()));
        assert_eq!(image::image_dimensions(&saved)?, (300, 450));
        fs::write(cache.0.join("other.png"), b"keep")?;
        cache.clear()?;
        assert!(cache.get(url).is_none());
        assert!(cache.0.join("other.png").exists());
        Ok(())
    }
}
