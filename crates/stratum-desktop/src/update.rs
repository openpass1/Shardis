//! Release discovery is independent of the torrent session. Only an explicit
//! user action can download and install an asset for the current channel.
use std::{io::Write, time::Duration};

use anyhow::{Context, Result, ensure};
use reqwest::Client;
use semver::Version;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use stratum_core::UpdateChannel;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
const REPOSITORY: &str = "openpass1/Shardis";
const MAX_SIZE: u64 = 256 * 1024 * 1024;

#[derive(Deserialize)]
struct Release {
    tag_name: String,
    draft: bool,
    prerelease: bool,
    assets: Vec<Asset>,
}

#[derive(Deserialize)]
struct Asset {
    name: String,
    size: u64,
    digest: Option<String>,
    // A missing, null or malformed label must not break release discovery.
    #[serde(default)]
    label: serde_json::Value,
}

#[derive(Debug, Clone)]
struct Engines {
    rqbit: String,
    libtorrent: String,
}

impl Engines {
    fn installed() -> Self {
        let mut libtorrent = shardis_libtorrent::version();
        // libtorrent reports a fourth revision component, e.g. 2.0.16.0.
        if libtorrent.split('.').count() == 4 && libtorrent.ends_with(".0") {
            libtorrent.truncate(libtorrent.len() - 2);
        }
        Self {
            rqbit: librqbit::version().to_owned(),
            libtorrent,
        }
    }

    fn from_asset(asset: &Asset) -> Option<Self> {
        fn numeric(input: &str) -> Option<String> {
            // Four versions and both arrows fit in 73 characters.
            if input.len() > 10 {
                return None;
            }
            let v = Version::parse(input).ok()?;
            (v.pre.is_empty() && v.build.is_empty() && v.major.max(v.minor).max(v.patch) <= 999)
                .then(|| v.to_string())
        }

        // Only accept the exact display label emitted by release.yml.
        let label = asset.label.as_str()?;
        if label.len() > 128 {
            return None;
        }
        let (rqbit, libtorrent) = label
            .strip_prefix(&asset.name)?
            .strip_prefix(" (librqbit ")?
            .strip_suffix(')')?
            .split_once(", libtorrent ")?;
        Some(Self {
            rqbit: numeric(rqbit)?,
            libtorrent: numeric(libtorrent)?,
        })
    }

    fn summary(&self, previous: Option<&Self>) -> String {
        fn change(new: &str, old: Option<&str>) -> String {
            match old {
                Some(old) if old != new => format!("{old} → {new}"),
                _ => new.to_owned(),
            }
        }
        format!(
            "librqbit {}   ·   libtorrent {}",
            change(&self.rqbit, previous.map(|p| p.rqbit.as_str())),
            change(&self.libtorrent, previous.map(|p| p.libtorrent.as_str())),
        )
    }
}

pub fn installed_engines() -> String {
    Engines::installed().summary(None)
}

#[derive(Debug, Clone)]
pub struct Update {
    pub version: Version,
    pub preview: bool,
    size: u64,
    digest: String,
    engines: Option<Engines>,
}

fn select(releases: Vec<Release>, channel: UpdateChannel, current: &Version) -> Option<Update> {
    releases
        .into_iter()
        .filter_map(|release| {
            let version = Version::parse(release.tag_name.strip_prefix('v')?).ok()?;
            let preview = release.prerelease || !version.pre.is_empty();
            if release.draft
                || (channel == UpdateChannel::Stable && preview)
                || !version.build.is_empty()
                || version.cmp_precedence(current).is_le()
            {
                return None;
            }
            let asset = release
                .assets
                .into_iter()
                .find(|a| a.name == filename(&version))?;
            let digest = asset
                .digest
                .as_deref()?
                .strip_prefix("sha256:")?
                .to_ascii_lowercase();
            if digest.len() != 64
                || !digest.bytes().all(|c| c.is_ascii_hexdigit())
                || !(1..=MAX_SIZE).contains(&asset.size)
            {
                return None;
            }
            Some(Update {
                version,
                preview,
                size: asset.size,
                digest,
                engines: Engines::from_asset(&asset),
            })
        })
        .max_by(|a, b| a.version.cmp(&b.version))
}

fn filename(version: &Version) -> String {
    format!("Shardis-{version}-windows-x64.exe")
}

fn releases_url() -> String {
    format!("https://api.github.com/repos/{REPOSITORY}/releases?per_page=100")
}

// Never use a download URL supplied by release notes or asset metadata.
fn download_url(version: &Version) -> String {
    format!(
        "https://github.com/{REPOSITORY}/releases/download/v{version}/{}",
        filename(version)
    )
}

fn client() -> Result<Client> {
    Ok(Client::builder()
        .user_agent(concat!("Shardis/", env!("CARGO_PKG_VERSION")))
        .https_only(true)
        .connect_timeout(Duration::from_secs(10))
        .build()?)
}

pub async fn check(channel: UpdateChannel) -> Result<Option<Update>> {
    let releases = client()?
        .get(releases_url())
        .timeout(Duration::from_secs(25))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(select(releases, channel, &Version::parse(VERSION)?))
}

impl Update {
    pub fn engine_summary(&self) -> String {
        match &self.engines {
            Some(engines) => engines.summary(Some(&Engines::installed())),
            None => crate::i18n::text("Версии движков в выпуске не указаны").to_owned(),
        }
    }

    fn verify(&self, len: u64, hash: Sha256) -> Result<()> {
        ensure!(
            len == self.size && format!("{:x}", hash.finalize()) == self.digest,
            crate::i18n::text("Размер или SHA-256 не совпадает. Установка отменена")
        );
        Ok(())
    }

    pub async fn download(&self, mut progress: impl FnMut(u8)) -> Result<Package> {
        ensure!(
            cfg!(all(windows, target_arch = "x86_64")),
            crate::i18n::text("Требуется Windows x64")
        );
        let mut response = client()?
            .get(download_url(&self.version))
            .timeout(Duration::from_secs(300))
            .send()
            .await?
            .error_for_status()?;
        let mut file = tempfile::Builder::new()
            .prefix("shardis-")
            .suffix(".exe")
            .tempfile()?;
        let mut hash = Sha256::new();
        let mut len = 0;
        let mut percent = 0;
        while let Some(chunk) = response.chunk().await? {
            len += chunk.len() as u64;
            ensure!(
                len <= self.size,
                crate::i18n::text("Превышен размер пакета")
            );
            file.write_all(&chunk)?;
            hash.update(chunk);
            let next = (len * 100 / self.size) as u8;
            if next != percent {
                progress(next);
                percent = next;
            }
        }
        file.as_file().sync_all()?;
        self.verify(len, hash)?;
        Ok(Package {
            file: file.into_temp_path(),
            release: self.clone(),
        })
    }
}

/// A package can only be obtained from a verified download.
pub struct Package {
    file: tempfile::TempPath,
    release: Update,
}

impl Update {
    fn verify_file(&self, path: &std::path::Path) -> Result<()> {
        let mut file = std::fs::File::open(path)?;
        let mut hash = Sha256::new();
        let size = std::io::copy(&mut file, &mut hash)?;
        self.verify(size, hash)
    }
}

/// The Windows self-replace implementation relocates the running exe before
/// copying its successor. Preserve a second copy until the new process starts.
pub fn install(package: Package, guard: std::fs::File) -> Result<()> {
    package.release.verify_file(&package.file)?;
    let exe = std::env::current_exe()?;
    let folder = exe
        .parent()
        .context(crate::i18n::text("Не найдена папка приложения"))?;
    let backup = tempfile::Builder::new()
        .prefix("Shardis-")
        .suffix(".previous")
        .tempfile_in(folder)
        .context(crate::i18n::text(
            "Для обновления нужна запись в папку программы",
        ))?
        .into_temp_path();
    std::fs::copy(&exe, &backup)?;
    let swap = || -> Result<()> {
        self_replace::self_replace(&package.file)
            .context(crate::i18n::text("Не удалось заменить программу"))?;
        package.release.verify_file(&exe)?;
        // Keep the profile locked through verification and replacement.
        // On Windows closing a handle may release the lock asynchronously.
        fs2::FileExt::unlock(&guard).context(crate::i18n::text(
            "Не удалось освободить профиль для перезапуска",
        ))?;
        drop(guard);
        std::process::Command::new(&exe)
            .spawn()
            .context(crate::i18n::text("Не удалось запустить новую версию"))?;
        Ok(())
    };
    if let Err(e) = swap() {
        if let Err(err) = backup.persist(&exe) {
            let path = err
                .path
                .keep()
                .context(crate::i18n::text("Не удалось восстановить программу"))?;
            anyhow::bail!(crate::tr_format!(
                "{e:#}. Резервная копия сохранена в {}",
                "{e:#}. Backup saved in {}",
                path.display()
            ));
        }
        return Err(e.context(crate::i18n::text("Предыдущая версия восстановлена")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn release(ver: &str) -> Release {
        Release {
            tag_name: format!("v{ver}"),
            draft: false,
            prerelease: false,
            assets: vec![Asset {
                name: filename(&ver.parse().unwrap()),
                size: 3,
                digest: Some(format!("sha256:{:x}", Sha256::digest(b"abc"))),
                label: serde_json::Value::Null,
            }],
        }
    }

    #[test]
    fn updates_use_the_current_repository_without_a_rename_redirect() {
        assert_eq!(
            releases_url(),
            "https://api.github.com/repos/openpass1/Shardis/releases?per_page=100"
        );
        assert_eq!(
            download_url(&Version::parse("1.2.3-alpha.4").unwrap()),
            "https://github.com/openpass1/Shardis/releases/download/v1.2.3-alpha.4/Shardis-1.2.3-alpha.4-windows-x64.exe"
        );
    }

    #[test]
    fn engine_labels_compare_the_exact_executable_with_the_linked_versions() {
        let current = Engines::installed();
        assert_eq!(current.rqbit, librqbit::version());
        assert_eq!(
            format!("{}.0", current.libtorrent),
            shardis_libtorrent::version()
        );
        let mut next = release("1.2.3");
        next.assets[0].label = format!(
            "Shardis-1.2.3-windows-x64.exe (librqbit {}, libtorrent {})",
            current.rqbit, current.libtorrent
        )
        .into();
        let update = select(vec![next], UpdateChannel::Stable, &Version::new(1, 0, 0)).unwrap();
        assert_eq!(update.engine_summary(), installed_engines());
        assert!(!update.engine_summary().contains('→'));

        let mut next = release("1.2.3");
        next.assets[0].label =
            "Shardis-1.2.3-windows-x64.exe (librqbit 9.1.10, libtorrent 2.0.16)".into();
        let engines = Engines::from_asset(&next.assets[0]).unwrap();
        let mut old = Engines {
            rqbit: "9.1.9".into(),
            libtorrent: "2.0.16".into(),
        };
        assert_eq!(
            engines.summary(Some(&old)),
            "librqbit 9.1.9 → 9.1.10   ·   libtorrent 2.0.16"
        );
        old.libtorrent = "2.0.17".into();
        assert_eq!(
            engines.summary(Some(&old)),
            "librqbit 9.1.9 → 9.1.10   ·   libtorrent 2.0.17 → 2.0.16"
        );
    }

    #[test]
    fn absent_or_invalid_labels_do_not_block_verified_updates_or_supply_display_text() {
        let mut asset = serde_json::json!({
            "name": "Shardis-1.2.3-windows-x64.exe",
            "size": 3,
            "digest": format!("sha256:{:x}", Sha256::digest(b"abc"))
        });
        for label in [
            None,
            Some(serde_json::Value::Null),
            Some(serde_json::json!({"unexpected": "field"})),
            Some("Shardis-1.2.4-windows-x64.exe (librqbit 9.1.0, libtorrent 2.0.16)".into()),
            Some("Shardis-1.2.3-windows-x64.exe (librqbit 09.1.0, libtorrent 2.0.16)".into()),
            Some("Shardis-1.2.3-windows-x64.exe (librqbit 1.0.0-rc, libtorrent 2.0.16)".into()),
            Some("Shardis-1.2.3-windows-x64.exe (librqbit 9.1.0, libtorrent 2.0.16+1)".into()),
            Some("Shardis-1.2.3-windows-x64.exe (librqbit 9.1.0, libtorrent 2.0.16)\ntext".into()),
            Some("Shardis-1.2.3-windows-x64.exe (librqbit 1000.1.0, libtorrent 2.0.16)".into()),
            Some("Shardis-1.2.3-windows-x64.exe (librqbit 9.1.0, libtorrent 999.999.999)".into()),
            Some("Shardis-1.2.3-windows-x64.exe (librqbit 9.1.0, libtorrent 2.0)".into()),
            Some("x".repeat(1024).into()),
        ] {
            if let Some(label) = label {
                asset["label"] = label;
            }
            let mut next = release("1.2.3");
            // Metadata on a different file is not a fallback for the updater.
            next.assets[0].name = "Shardis-1.2.3-Setup-x64.exe".into();
            next.assets[0].label =
                "Shardis-1.2.3-Setup-x64.exe (librqbit 9.1.0, libtorrent 2.0.16)".into();
            next.assets
                .push(serde_json::from_value(asset.clone()).unwrap());
            let update = select(vec![next], UpdateChannel::Stable, &Version::new(1, 0, 0)).unwrap();
            assert_eq!(
                update.engine_summary(),
                "Версии движков в выпуске не указаны"
            );
            assert!(update.verify(3, Sha256::new().chain_update(b"abc")).is_ok());
        }
    }

    #[test]
    fn first_stable_release_is_offered_to_both_alpha_channels() {
        let current = Version::parse("0.2.0-alpha.38").unwrap();
        for channel in [UpdateChannel::Stable, UpdateChannel::PreRelease] {
            let update = select(vec![release("1.0.0")], channel, &current).unwrap();
            assert_eq!(update.version, Version::new(1, 0, 0));
            assert!(!update.preview);
            assert!(select(vec![release("1.0.0")], channel, &update.version).is_none());
        }
    }

    #[test]
    fn channels_filter_drafts_and_compare_numerically_without_downgrades() {
        client().expect("TLS backend is available");
        let feed = || {
            let mut hidden = release("4.0.0");
            hidden.draft = true;
            let mut preview = release("1.11.0");
            preview.prerelease = true;
            let mut wrong = release("3.0.0");
            wrong.assets[0].name = "other.exe".into();
            let mut unverified = release("2.0.0");
            unverified.assets[0].digest = None;
            vec![
                hidden,
                preview,
                wrong,
                unverified,
                release("1.10.0"),
                release("1.9.9"),
                release("1.12.0-rc.2"),
            ]
        };
        let current = Version::new(1, 0, 0);
        let stable = select(feed(), UpdateChannel::Stable, &current).unwrap();
        assert_eq!(stable.version, Version::new(1, 10, 0));
        let pre = select(feed(), UpdateChannel::PreRelease, &current).unwrap();
        assert_eq!(pre.version.to_string(), "1.12.0-rc.2");
        assert!(select(feed(), UpdateChannel::Stable, &pre.version).is_none());
        assert!(select(feed(), UpdateChannel::PreRelease, &pre.version).is_none());
        assert!(select(vec![release("1.12.0")], UpdateChannel::Stable, &pre.version).is_some());
        assert!(stable.verify(3, Sha256::new().chain_update(b"abc")).is_ok());
        assert!(
            stable
                .verify(3, Sha256::new().chain_update(b"abd"))
                .is_err()
        );
        assert!(
            stable
                .verify(2, Sha256::new().chain_update(b"abc"))
                .is_err()
        );
    }

    // Only the isolated copy of the test runner ever replaces itself.
    #[test]
    fn replace_and_restart() -> Result<()> {
        use std::{env, fs, process::Command};
        const COPY: &str = "Shardis-update-test.exe";
        let exe = env::current_exe()?;
        if exe.file_name().unwrap() == COPY && env::var_os("STRATUM_UPDATER_CHILD").is_some() {
            let candidate = exe.with_file_name("candidate.exe");
            let bytes = fs::read(&candidate)?;
            let release = Update {
                version: Version::new(1, 2, 3),
                preview: false,
                digest: format!("{:x}", Sha256::digest(&bytes)),
                size: bytes.len() as u64,
                engines: None,
            };
            let guard = fs::File::create(exe.with_file_name("session.lock"))?;
            fs2::FileExt::try_lock_exclusive(&guard)?;
            return install(
                Package {
                    file: tempfile::TempPath::try_from_path(candidate)?,
                    release,
                },
                guard,
            );
        }
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let source = root.join("candidate.rs");
        fs::write(
            &source,
            r#"fn main(){ std::fs::write("restarted",b"OK").unwrap(); }"#,
        )?;
        let built = Command::new("rustc")
            .arg(&source)
            .arg("-o")
            .arg(root.join("candidate.exe"))
            .current_dir(root)
            .status()?;
        ensure!(built.success(), "cannot build update fixture");
        let copy = root.join(COPY);
        fs::copy(exe, &copy)?;
        let status = Command::new(copy)
            .args(["--exact", "update::tests::replace_and_restart"])
            .env("STRATUM_UPDATER_CHILD", "yes")
            .current_dir(root)
            .status()?;
        assert!(status.success());
        for _ in 0..100 {
            if fs::read(root.join("restarted")).is_ok_and(|b| b == b"OK") {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        anyhow::bail!("replacement executable did not restart")
    }
}
