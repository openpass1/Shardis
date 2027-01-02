//! Open a provider’s key page only after an explicit click. The URL never
//! contains an entered key, a movie title or a value supplied by a provider.
use super::{Provider, text};
use anyhow::{Context, Result, ensure};

fn key_page(provider: Provider) -> Option<&'static str> {
    match provider {
        Provider::Tmdb => Some("https://www.themoviedb.org/settings/api"),
        Provider::Kinopoisk => Some("https://kinopoiskapiunofficial.tech/"),
        Provider::Poiskkino => Some("https://poiskkino.dev/"),
        Provider::Fanart => Some("https://fanart.tv/get-an-api-key/"),
        Provider::Local | Provider::Wikimedia | Provider::Mixed => None,
    }
}

pub(super) fn open(provider: Provider) -> Result<()> {
    let url = key_page(provider).context(text(
        "Для этого источника ключ не нужен.",
        "This source does not require an API key.",
    ))?;
    ensure!(
        launch(url),
        text(
            "Не удалось открыть браузер по умолчанию.",
            "Could not open the default browser.",
        )
    );
    Ok(())
}

#[cfg(windows)]
#[allow(unsafe_code)]
fn launch(url: &'static str) -> bool {
    use std::ptr;
    use windows_sys::Win32::UI::{Shell::ShellExecuteW, WindowsAndMessaging::SW_SHOWNORMAL};

    let url: Vec<u16> = url.encode_utf16().chain([0]).collect();
    // SAFETY: both UTF-16 strings are NUL-terminated and live for the call.
    // The optional window, parameters and working directory may be null.
    let result = unsafe {
        ShellExecuteW(
            ptr::null_mut(),
            windows_sys::w!("open"),
            url.as_ptr(),
            ptr::null(),
            ptr::null(),
            SW_SHOWNORMAL,
        )
    };
    // ShellExecuteW returns an integer status in an HINSTANCE, successful above 32.
    result as isize > 32
}

#[cfg(not(windows))]
fn launch(url: &'static str) -> bool {
    use std::process::{Command, Stdio};

    let opener = if cfg!(target_os = "macos") {
        "/usr/bin/open"
    } else {
        "xdg-open"
    };
    let Ok(mut child) = Command::new(opener)
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    else {
        return false;
    };
    // xdg-open may stay alive until the browser closes.
    std::thread::spawn(move || {
        let _ = child.wait();
    });
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_pages_are_fixed_https_destinations() {
        assert_eq!(
            key_page(Provider::Tmdb),
            Some("https://www.themoviedb.org/settings/api")
        );
        assert_eq!(
            key_page(Provider::Kinopoisk),
            Some("https://kinopoiskapiunofficial.tech/")
        );
        assert_eq!(
            key_page(Provider::Poiskkino),
            Some("https://poiskkino.dev/")
        );
        assert_eq!(
            key_page(Provider::Fanart),
            Some("https://fanart.tv/get-an-api-key/")
        );
    }

    #[test]
    fn keyless_sources_have_no_link() {
        assert_eq!(key_page(Provider::Local), None);
        assert_eq!(key_page(Provider::Wikimedia), None);
        assert_eq!(key_page(Provider::Mixed), None);
    }
}
