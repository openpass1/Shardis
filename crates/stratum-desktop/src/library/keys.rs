//! Store API tokens separately from the library, settings and queue.
use super::Provider;
use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};
use std::path::Path;

// CRED_MAX_CREDENTIAL_BLOB_SIZE. Each provider has a separate credential.
const MAX_BYTES: usize = 2560;

pub(super) fn valid(key: &str) -> bool {
    (1..=MAX_BYTES).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_graphic())
}

fn invalid_key() -> &'static str {
    if crate::i18n::english() {
        "Check the API key. Enter up to 2560 ASCII characters without spaces."
    } else {
        "Проверьте ключ API. Допустимо до 2560 символов ASCII без пробелов."
    }
}

pub(super) struct Keys {
    profile: String,
    #[cfg(any(not(windows), test))]
    memory: std::collections::HashMap<String, String>,
}

impl Keys {
    pub(super) fn new(profile: &Path) -> Self {
        // Never put a user directory in the visible Credential Manager target.
        // Hash the full path without lossy conversion of non-Unicode names.
        let digest = Sha256::digest(profile.as_os_str().as_encoded_bytes());
        Self {
            profile: format!("{digest:x}"),
            #[cfg(any(not(windows), test))]
            memory: Default::default(),
        }
    }

    fn target(&self, provider: Provider) -> Option<String> {
        let name = match provider {
            Provider::Local | Provider::Wikimedia | Provider::Mixed => return None,
            Provider::Tmdb => "tmdb",
            Provider::Kinopoisk => "kinopoisk",
            Provider::Poiskkino => "poiskkino",
            Provider::Fanart => "fanart",
        };
        Some(format!("Shardis:library:{name}:{}", self.profile))
    }

    pub(super) fn load(&self, provider: Provider) -> Result<Option<String>> {
        let Some(target) = self.target(provider) else {
            return Ok(None);
        };
        #[cfg(all(windows, not(test)))]
        {
            native::read(&target)
        }
        #[cfg(any(not(windows), test))]
        {
            Ok(self.memory.get(&target).cloned())
        }
    }

    pub(super) fn save(&mut self, provider: Provider, key: &str) -> Result<()> {
        let Some(target) = self.target(provider) else {
            anyhow::bail!(if crate::i18n::english() {
                "This source does not require an API key."
            } else {
                "Для этого источника ключ не нужен."
            });
        };
        ensure!(valid(key), invalid_key());
        #[cfg(all(windows, not(test)))]
        native::write(&target, key)?;
        #[cfg(any(not(windows), test))]
        self.memory.insert(target, key.to_owned());
        Ok(())
    }

    pub(super) fn remove(&mut self, provider: Provider) -> Result<()> {
        let Some(target) = self.target(provider) else {
            return Ok(());
        };
        #[cfg(all(windows, not(test)))]
        native::remove(&target)?;
        #[cfg(any(not(windows), test))]
        self.memory.remove(&target);
        Ok(())
    }
}

#[cfg(all(windows, not(test)))]
#[allow(unsafe_code)]
mod native {
    use super::{MAX_BYTES, invalid_key, valid};
    use anyhow::{Context, Result, ensure};
    use std::{io, ptr, slice};
    use windows_sys::Win32::{
        Foundation::ERROR_NOT_FOUND,
        Security::Credentials::{
            CRED_MAX_CREDENTIAL_BLOB_SIZE, CRED_PERSIST_LOCAL_MACHINE, CRED_TYPE_GENERIC,
            CREDENTIALW, CredDeleteW, CredFree, CredReadW, CredWriteW,
        },
    };

    const _: () = assert!(MAX_BYTES <= CRED_MAX_CREDENTIAL_BLOB_SIZE as usize);

    fn wide(target: &str) -> Vec<u16> {
        target.encode_utf16().chain([0]).collect()
    }

    // CredReadW returns a single allocation containing the credential and its blob.
    struct Credential(*mut CREDENTIALW);

    impl Drop for Credential {
        fn drop(&mut self) {
            // SAFETY: this guard exclusively owns a successful CredReadW result.
            unsafe { CredFree(self.0.cast()) };
        }
    }

    pub(super) fn read(target: &str) -> Result<Option<String>> {
        let target = wide(target);
        let mut raw = ptr::null_mut();
        // SAFETY: target is NUL-terminated and raw receives the output pointer.
        if unsafe { CredReadW(target.as_ptr(), CRED_TYPE_GENERIC, 0, &mut raw) } == 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(ERROR_NOT_FOUND as i32) {
                return Ok(None);
            }
            return Err(err.into());
        }
        ensure!(!raw.is_null(), invalid_key());
        let guard = Credential(raw);
        // SAFETY: the successful call returned a non-null allocation held by guard.
        let entry = unsafe { &*guard.0 };
        let size = entry.CredentialBlobSize as usize;
        ensure!(
            (1..=MAX_BYTES).contains(&size) && !entry.CredentialBlob.is_null(),
            invalid_key()
        );
        // SAFETY: CredReadW supplies exactly size accessible bytes until CredFree.
        let bytes = unsafe { slice::from_raw_parts(entry.CredentialBlob, size) };
        let key = str::from_utf8(bytes)
            .ok()
            .filter(|s| valid(s))
            .context(invalid_key())?;
        Ok(Some(key.to_owned()))
    }

    pub(super) fn write(target: &str, key: &str) -> Result<()> {
        let mut target = wide(target);
        let entry = CREDENTIALW {
            Type: CRED_TYPE_GENERIC,
            TargetName: target.as_mut_ptr(),
            CredentialBlobSize: key.len() as u32,
            CredentialBlob: key.as_ptr().cast_mut(),
            Persist: CRED_PERSIST_LOCAL_MACHINE,
            ..Default::default()
        };
        // SAFETY: CredWriteW only reads its input. The NUL-terminated name and
        // the bounded, opaque byte string live through this synchronous call.
        if unsafe { CredWriteW(&entry, 0) } == 0 {
            return Err(io::Error::last_os_error().into());
        }
        Ok(())
    }

    pub(super) fn remove(target: &str) -> Result<()> {
        let target = wide(target);
        // SAFETY: target is a live NUL-terminated string for this call.
        if unsafe { CredDeleteW(target.as_ptr(), CRED_TYPE_GENERIC, 0) } == 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(ERROR_NOT_FOUND as i32) {
                return Err(err.into());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Provider::{Fanart, Kinopoisk, Local, Mixed, Poiskkino, Tmdb, Wikimedia};

    #[test]
    fn targets_separate_profiles_and_providers() {
        let a = Keys::new(Path::new("profile-a"));
        let b = Keys::new(Path::new("profile-b"));
        let target = a.target(Tmdb).unwrap();
        assert_eq!(
            a.target(Tmdb),
            Keys::new(Path::new("profile-a")).target(Tmdb)
        );
        assert_ne!(a.target(Tmdb), b.target(Tmdb));
        assert_ne!(a.target(Tmdb), a.target(Kinopoisk));
        assert!(!target.contains("profile-a"));
        assert!(a.target(Local).is_none());
    }

    #[test]
    fn replacing_and_removing_a_key_is_scoped_and_idempotent() -> Result<()> {
        let mut keys = Keys::new(Path::new("test"));
        assert!(keys.load(Tmdb)?.is_none());
        keys.save(Tmdb, "test-1")?;
        keys.save(Kinopoisk, "test-2")?;
        keys.save(Tmdb, "test-3")?;
        assert!(keys.load(Tmdb)?.as_deref() == Some("test-3"));
        keys.remove(Tmdb)?;
        keys.remove(Tmdb)?;
        assert!(keys.load(Tmdb)?.is_none());
        assert!(keys.load(Kinopoisk)?.as_deref() == Some("test-2"));
        assert!(keys.save(Local, "test-4").is_err());
        assert!(keys.load(Local)?.is_none());
        Ok(())
    }

    #[test]
    fn invalid_input_never_overwrites_or_appears_in_errors() -> Result<()> {
        let mut keys = Keys::new(Path::new("test"));
        keys.save(Tmdb, "valid.test-token_1")?;
        assert!(valid(&"x".repeat(MAX_BYTES)));
        for bad in [
            "",
            "x y",
            "x\r\ny",
            "x\0y",
            "x\x7f",
            "тест",
            &"x".repeat(MAX_BYTES + 1),
        ] {
            let err = keys.save(Tmdb, bad).unwrap_err();
            assert!(bad.is_empty() || !format!("{err:?}").contains(bad));
        }
        assert!(keys.load(Tmdb)?.as_deref() == Some("valid.test-token_1"));
        Ok(())
    }

    #[test]
    fn auxiliary_credentials_are_independent_and_mixed_has_no_key() -> Result<()> {
        let mut keys = Keys::new(Path::new("test"));
        keys.save(Kinopoisk, "test-kp")?;
        keys.save(Poiskkino, "test-poisk")?;
        keys.save(Fanart, "test-project")?;
        for source in [Mixed, Local, Wikimedia] {
            assert!(keys.save(source, "unused").is_err());
            assert!(keys.load(source)?.is_none());
            keys.remove(source)?;
        }
        assert_eq!(keys.load(Poiskkino)?.as_deref(), Some("test-poisk"));
        keys.remove(Poiskkino)?;
        assert!(keys.load(Poiskkino)?.is_none());
        assert_eq!(keys.load(Kinopoisk)?.as_deref(), Some("test-kp"));
        assert_eq!(keys.load(Fanart)?.as_deref(), Some("test-project"));
        assert!(keys.load(Tmdb)?.is_none());
        Ok(())
    }
}
