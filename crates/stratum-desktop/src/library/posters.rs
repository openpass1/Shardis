//! Decode only bounded image responses off the UI thread. The UI gets local,
//! re-encoded thumbnails and never interprets a remote path as a filename.
use std::{
    fs,
    io::{Cursor, Write},
    path::{Path, PathBuf},
};

use anyhow::{Result, ensure};
use image::{ImageFormat, ImageReader, Limits};
use sha2::{Digest, Sha256};

use crate::monitor::ordinary_path;

pub(super) struct Cache(PathBuf);

impl Cache {
    pub(super) fn new(profile: &Path) -> Self {
        Self(profile.join("library-posters"))
    }

    fn path(&self, url: &str) -> PathBuf {
        self.0
            .join(format!("{:x}.png", Sha256::digest(url.as_bytes())))
    }

    pub(super) fn get(&self, url: &str) -> Option<PathBuf> {
        let path = self.path(url);
        if !ordinary_path(&self.0, true)
            || !ordinary_path(&path, false)
            || path.metadata().ok()?.len() > 1024 * 1024
        {
            return None;
        }
        let (w, h) = ImageReader::open(&path).ok()?.into_dimensions().ok()?;
        (w <= 300 && h <= 450).then_some(path)
    }

    pub(super) fn put(&self, url: &str, bytes: &[u8]) -> Result<PathBuf> {
        // A poster URL ending in .jpg can point to a PNG or WebP on the CDN.
        // No other formats (e.g. SVG) are allowed, even if enabled by Slint.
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
        limits.max_alloc = Some(32 * 1024 * 1024);
        reader.limits(limits);
        let bitmap = reader.decode()?.thumbnail(300, 450);
        if !self.0.exists() {
            fs::create_dir(&self.0)?;
        }
        ensure!(ordinary_path(&self.0, true), "Invalid poster directory");
        let mut file = tempfile::NamedTempFile::new_in(&self.0)?;
        bitmap.write_to(file.as_file_mut(), ImageFormat::Png)?;
        file.flush()?;
        let path = self.path(url);
        file.persist(&path)?;
        Ok(path)
    }

    // Keep only a re-encoded thumbnail. Never persist the path the user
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
                    .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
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
    fn posters_use_image_bytes_instead_of_url_suffix() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::new(dir.path());
        let url = "https://example.invalid/1.jpg";
        for format in [ImageFormat::Png, ImageFormat::WebP] {
            let mut bytes = Cursor::new(Vec::new());
            image::RgbaImage::new(480, 720).write_to(&mut bytes, format)?;
            let path = cache.put(url, bytes.get_ref())?;
            assert_eq!(image::image_dimensions(&path)?, (300, 450));
            assert_eq!(image::guess_format(&fs::read(path)?)?, ImageFormat::Png);
            cache.clear()?;
        }
        let mut bytes = Cursor::new(Vec::new());
        image::RgbImage::new(2049, 1).write_to(&mut bytes, ImageFormat::Png)?;
        assert!(cache.put(url, bytes.get_ref()).is_err());
        assert!(cache.put(url, b"<svg></svg>").is_err());
        assert!(cache.get(url).is_none());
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
