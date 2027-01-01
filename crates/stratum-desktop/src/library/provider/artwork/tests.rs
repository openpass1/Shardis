use super::super::tests::poster_response;
use super::*;
use std::io::Cursor;

const PREVIEW: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp_small/301.jpg";
const FULL: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp/301.jpg";
const DIRECT: &str = "https://st.kp.yandex.net/images/film_iphone/iphone360_301.jpg";
const COMMONS: &str =
    "https://upload.wikimedia.org/wikipedia/commons/thumb/a/ab/Example.jpg/330px-Example.jpg";

fn bitmap(format: ImageFormat) -> Vec<u8> {
    let mut buffer = Cursor::new(Vec::new());
    image::RgbImage::new(4, 6)
        .write_to(&mut buffer, format)
        .unwrap();
    buffer.into_inner()
}

#[tokio::test]
async fn kinopoisk_uses_the_same_id_on_the_thumbnail_host() {
    let jpeg = bitmap(ImageFormat::Jpeg);
    for (offline, expected) in [
        (true, vec![PREVIEW, DIRECT]),
        (false, vec![PREVIEW, FULL, DIRECT]),
    ] {
        let mut visited = Vec::new();
        let bytes = download(Provider::Kinopoisk, PREVIEW, jpeg.len(), async |target| {
            visited.push(target.to_string());
            match target.as_str() {
                DIRECT => poster_response("200 OK\r\nContent-Type: image/jpg", &jpeg).await,
                _ if offline => Err("internal diagnostics".to_owned()),
                _ => poster_response("404 Not Found", &[]).await,
            }
        })
        .await
        .unwrap();
        assert_eq!(visited, expected);
        assert_eq!(bytes, jpeg);
    }
}

#[tokio::test]
async fn blocked_and_rate_limited_posters_never_try_another_route() {
    for header in [
        "401 Unauthorized",
        "403 Forbidden",
        "503 Busy\r\nRetry-After: 60",
    ] {
        let mut calls = 0;
        let reason = download(Provider::Kinopoisk, PREVIEW, 2048, async |_| {
            calls += 1;
            poster_response(header, b"private server diagnostics").await
        })
        .await
        .unwrap_err();
        assert_eq!(calls, 1);
        assert!(reason.contains(&header[..3]));
        assert!(!reason.contains("private"));
    }
    let reason = download(Provider::Kinopoisk, FULL, 2048, async |_| {
        Err(format!("{FULL}?private=yes"))
    })
    .await
    .unwrap_err();
    assert_eq!(reason, Failure::Connection.reason());
}

#[tokio::test]
async fn generic_binary_responses_require_a_supported_image_signature_and_fit_the_limit() {
    for format in [ImageFormat::Jpeg, ImageFormat::Png, ImageFormat::WebP] {
        let bytes = bitmap(format);
        let result = download(Provider::Kinopoisk, DIRECT, bytes.len(), async |_| {
            poster_response("200 OK\r\nContent-Type: application/octet-stream", &bytes).await
        })
        .await
        .unwrap();
        assert_eq!(result, bytes);
    }
    let png = bitmap(ImageFormat::Png);
    for (mime, bytes) in [
        ("image/jpg", png.as_slice()),
        ("application/octet-stream", b"GIF89a"),
        ("application/octet-stream", b"<svg/>"),
    ] {
        let reason = download(Provider::Kinopoisk, DIRECT, 2048, async |_| {
            poster_response(&format!("200 OK\r\nContent-Type: {mime}"), bytes).await
        })
        .await
        .unwrap_err();
        assert_eq!(reason, Failure::Format.reason());
    }
    let mut calls = 0;
    let reason = download(Provider::Kinopoisk, PREVIEW, png.len() - 1, async |_| {
        calls += 1;
        poster_response("200 OK\r\nContent-Type: application/octet-stream", &png).await
    })
    .await
    .unwrap_err();
    assert_eq!(reason, Failure::Size.reason());
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn commons_thumbnails_must_be_direct() {
    assert!(allowed_poster(Provider::Wikimedia, COMMONS));
    assert!(!allowed_poster(Provider::Kinopoisk, COMMONS));
    assert!(!allowed_poster(Provider::Wikimedia, PREVIEW));
    let mut calls = 0;
    let error = download(Provider::Wikimedia, COMMONS, 2048, async |_| {
        calls += 1;
        poster_response(&format!("302 Found\r\nLocation: {DIRECT}"), &[]).await
    })
    .await
    .unwrap_err();
    assert_eq!(error, invalid_address());
    assert_eq!(calls, 1);
}
