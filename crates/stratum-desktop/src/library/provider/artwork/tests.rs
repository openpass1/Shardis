use super::super::tests::poster_response;
use super::*;
use image::ImageFormat;
use std::io::Cursor;

const PREVIEW: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp_small/301.jpg";
const FULL: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp/301.jpg";
const DIRECT: &str = "https://st.kp.yandex.net/images/film_iphone/iphone360_301.jpg";
const AVATAR: &str = "https://avatars.mds.yandex.net/get-kinopoisk-image/1773646/a12b-34cd/300x450";
const KP_LARGE: &str = "https://st.kp.yandex.net/images/film_big/301.jpg";
const TMDB_GRID: &str = "https://image.tmdb.org/t/p/w342/a12B.jpg";
const TMDB_DETAIL: &str = "https://image.tmdb.org/t/p/w780/a12B.jpg";
const FANART: &str = "https://assets.fanart.tv/fanart/movies/550/movieposter/poster.jpg";
const FANART_BIG: &str = "https://assets.fanart.tv/bigpreview/movies/550/movieposter/poster.jpg";
const FANART_SMALL: &str = "https://assets.fanart.tv/preview/movies/550/movieposter/poster.jpg";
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
async fn transport_errors_skip_the_other_size_and_pause_only_the_unreachable_host() {
    let hosts = Hosts::default();
    let mut visited = Vec::new();
    for (url, paused) in [
        (TMDB_DETAIL, false),
        ("https://image.tmdb.org/t/p/w780/different.jpg", true),
        (TMDB_GRID, true),
    ] {
        let err = download_with_hosts(&hosts, Provider::Tmdb, url, 4096, async |target| {
            visited.push(target.to_string());
            Err("connect_failed")
        })
        .await
        .unwrap_err();
        assert_eq!(err.pause, None);
        assert_eq!(err.host_pause.is_some(), paused);
        assert!(!err.message.contains("image.tmdb.org"));
    }
    assert_eq!(
        visited,
        [TMDB_DETAIL, "https://image.tmdb.org/t/p/w780/different.jpg"]
    );
    let jpeg = bitmap(ImageFormat::Jpeg);
    let bytes = download_with_hosts(
        &hosts,
        Provider::Kinopoisk,
        DIRECT,
        jpeg.len(),
        async |target| {
            assert_eq!(target.as_str(), DIRECT);
            poster_response("200 OK\r\nContent-Type: image/jpeg", &jpeg)
                .await
                .map_err(|_| "network")
        },
    )
    .await
    .unwrap();
    assert_eq!(bytes, jpeg);
}

#[tokio::test]
async fn kp_does_not_repeat_a_failed_connection_on_a_different_path() {
    let mut visited = Vec::new();
    let result = download(Provider::Kinopoisk, FULL, 4096, async |target| {
        visited.push(target.to_string());
        match target.as_str() {
            FULL => poster_response(&format!("301 Moved\r\nLocation: {KP_LARGE}"), &[]).await,
            KP_LARGE => Err("offline".to_owned()),
            _ => panic!("unexpected poster route"),
        }
    })
    .await;
    assert!(result.is_err());
    assert_eq!(visited, [FULL, KP_LARGE]);
}

#[tokio::test]
async fn rejected_kp_redirect_tries_only_a_known_thumbnail_for_the_original_id() {
    let jpeg = bitmap(ImageFormat::Jpeg);
    for bad in [
        "https://other.invalid/poster.jpg",
        "https://st.kp.yandex.net/images/film_iphone/iphone360_302.jpg",
        "//avatars.mds.yandex.net/get-kinopoisk-image/1/../abc/360",
    ] {
        let mut visited = Vec::new();
        let bytes = download(Provider::Kinopoisk, FULL, jpeg.len(), async |target| {
            visited.push(target.to_string());
            match target.as_str() {
                FULL => poster_response(&format!("301 Moved\r\nLocation: {KP_LARGE}"), &[]).await,
                KP_LARGE => poster_response(&format!("302 Found\r\nLocation: {bad}"), &[]).await,
                DIRECT => poster_response(&format!("302 Found\r\nLocation: {AVATAR}"), &[]).await,
                AVATAR => poster_response("200 OK\r\nContent-Type: image/jpeg", &jpeg).await,
                _ => panic!("unsafe poster route"),
            }
        })
        .await
        .unwrap();
        assert_eq!(visited, [FULL, KP_LARGE, DIRECT, AVATAR]);
        assert_eq!(bytes, jpeg);
    }
}

#[tokio::test]
async fn fanart_prefers_the_largest_working_size_and_keeps_one_body_budget() {
    let jpeg = bitmap(ImageFormat::Jpeg);
    for budget in [jpeg.len() + 5, jpeg.len() + 4] {
        let mut visited = Vec::new();
        let result = download(Provider::Fanart, FANART, budget, async |target| {
            visited.push(target.to_string());
            match target.as_str() {
                FANART => poster_response("200 OK\r\nContent-Type: image/jpeg", b"bogus").await,
                FANART_BIG => poster_response("404 Not Found", &[]).await,
                FANART_SMALL => poster_response("200 OK\r\nContent-Type: image/jpeg", &jpeg).await,
                _ => panic!("unknown Fanart size"),
            }
        })
        .await;
        assert_eq!(visited, [FANART, FANART_BIG, FANART_SMALL]);
        if budget == jpeg.len() + 5 {
            assert_eq!(result.unwrap(), jpeg);
        } else {
            assert_eq!(result.unwrap_err().message, Failure::Size.reason());
        }
    }
}

#[tokio::test]
#[ignore = "ten-second delayed HTTP body on a local socket"]
async fn slow_fanart_body_survives_the_metadata_deadline() {
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        time::sleep,
    };

    let jpeg = bitmap(ImageFormat::Jpeg);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(9))
        .build()
        .unwrap();
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut lines = BufReader::new(&mut socket).lines();
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.is_empty() {
                break;
            }
        }
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: image/jpeg\r\nContent-Length: {}\r\n\r\n",
            jpeg.len()
        );
        socket.write_all(header.as_bytes()).await.unwrap();
        socket.write_all(&jpeg[..5]).await.unwrap();
        sleep(Duration::from_secs(10)).await;
        socket.write_all(&jpeg[5..]).await.unwrap();
    };
    let receive = download(Provider::Fanart, FANART, 4096, async |target| {
        assert_eq!(target.as_str(), FANART);
        super::super::poster_request(client.get(format!("http://{address}")))
            .send()
            .await
            .map_err(|_| "failed".to_owned())
    });
    let ((), result) = tokio::join!(server, receive);
    assert_eq!(result.unwrap(), jpeg);
}

#[tokio::test]
async fn fanart_retries_one_smaller_size_after_interrupted_http_ok() {
    let jpeg = bitmap(ImageFormat::Jpeg);
    for recover in [true, false] {
        let mut visited = Vec::new();
        let result = download(Provider::Fanart, FANART, 4096, async |target| {
            visited.push(target.to_string());
            if target.as_str() == FANART_BIG && recover {
                return poster_response("200 OK\r\nContent-Type: image/jpeg", &jpeg).await;
            }
            let truncated =
                b"HTTP/1.1 200 OK\r\nContent-Type: image/jpeg\r\nContent-Length: 100\r\n\r\nshort";
            super::super::tests::loopback(truncated, async |request| {
                request
                    .send()
                    .await
                    .map_err(|_| "request failed".to_owned())
            })
            .await
        })
        .await;
        assert_eq!(visited, [FANART, FANART_BIG]);
        if recover {
            assert_eq!(result.unwrap(), jpeg);
        } else {
            assert_eq!(
                result.unwrap_err().message,
                Failure::BodyInterrupted.reason()
            );
        }
    }
}

#[tokio::test]
async fn fanart_and_kp_rate_limits_and_denials_stop_all_size_fallbacks() {
    for (provider, url) in [(Provider::Fanart, FANART), (Provider::Kinopoisk, FULL)] {
        for header in [
            "403 Forbidden",
            "429 Busy\r\nRetry-After: 30",
            "302 Found\r\nLocation: https://other.invalid/\r\nRetry-After: 30",
        ] {
            let mut calls = 0;
            let error = download(provider, url, 4096, async |_| {
                calls += 1;
                poster_response(header, &[]).await
            })
            .await
            .unwrap_err();
            assert_eq!(calls, 1);
            assert_eq!(error.host_pause, None);
            assert_eq!(
                error.pause,
                header
                    .contains("Retry-After")
                    .then(|| Duration::from_secs(30))
            );
        }
    }
}

#[tokio::test]
async fn full_size_requests_fall_back_to_the_same_film() {
    let jpeg = bitmap(ImageFormat::Jpeg);
    for (provider, small, full) in [
        (Provider::Tmdb, TMDB_GRID, TMDB_DETAIL),
        (Provider::Kinopoisk, PREVIEW, FULL),
        (Provider::Kinopoisk, DIRECT, KP_LARGE),
    ] {
        assert!(allowed_poster(provider, small));
        assert!(allowed_poster(provider, full));
        let target = preferred_url(provider, small);
        assert_eq!(target, full);
        assert_eq!(preferred_url(provider, full), full);
        let mut visited = Vec::new();
        let result = download(provider, &target, jpeg.len(), async |url| {
            visited.push(url.to_string());
            if url.as_str() == full {
                poster_response("404 Not Found", &[]).await
            } else {
                assert_eq!(url.as_str(), small);
                poster_response("200 OK\r\nContent-Type: image/jpeg", &jpeg).await
            }
        })
        .await
        .unwrap();
        assert_eq!(visited, [full, small]);
        assert_eq!(result, jpeg);
    }
}

#[test]
fn upgraded_urls_do_not_accept_invalid_or_unrelated_sources() {
    for (provider, url) in [
        (
            Provider::Tmdb,
            "https://image.tmdb.org/t/p/w342/../a12B.jpg",
        ),
        (
            Provider::Tmdb,
            "https://image.tmdb.org/t/p/w780/a12B.jpg?x=1",
        ),
        (
            Provider::Kinopoisk,
            "https://kinopoiskapiunofficial.tech/images/posters/kp_small/301.jpg?x=1",
        ),
        (Provider::Mixed, PREVIEW),
        (Provider::Local, TMDB_GRID),
        (Provider::Tmdb, PREVIEW),
    ] {
        let requested = preferred_url(provider, url);
        assert!(!allowed_poster(provider, &requested));
    }
}

#[tokio::test]
async fn large_kp_cdn_image_can_fall_back_within_three_redirects() {
    let jpeg = bitmap(ImageFormat::Jpeg);
    let too_large = vec![0u8; jpeg.len() + 1];
    let original = "https://avatars.mds.yandex.net/get-kinopoisk-image/1773646/a12b-34cd/orig";
    let mut visited = Vec::new();
    let bytes = download(Provider::Kinopoisk, FULL, jpeg.len(), async |target| {
        visited.push(target.to_string());
        match target.as_str() {
            FULL => poster_response(&format!("301 Moved\r\nLocation: {KP_LARGE}"), &[]).await,
            KP_LARGE => poster_response(&format!("302 Found\r\nLocation: {original}"), &[]).await,
            url if url == original => {
                poster_response("200 OK\r\nContent-Type: image/jpeg", &too_large).await
            }
            DIRECT => poster_response(&format!("302 Found\r\nLocation: {AVATAR}"), &[]).await,
            AVATAR => poster_response("200 OK\r\nContent-Type: image/jpeg", &jpeg).await,
            _ => panic!("unexpected poster route"),
        }
    })
    .await
    .unwrap();
    assert_eq!(visited, [FULL, KP_LARGE, original, DIRECT, AVATAR]);
    assert_eq!(bytes, jpeg);
}

#[tokio::test]
async fn relative_kinopoisk_redirects_keep_the_known_routes_and_film_id() {
    let jpeg = bitmap(ImageFormat::Jpeg);
    let mut visited = Vec::new();
    let bytes = download(Provider::Kinopoisk, PREVIEW, jpeg.len(), async |target| {
        visited.push(route(Provider::Kinopoisk, target.as_str()));
        let location = match target.as_str() {
            PREVIEW => "/images/posters/kp/301.jpg",
            FULL => "//st.kp.yandex.net/images/film_iphone/iphone360_301.jpg",
            DIRECT => "//avatars.mds.yandex.net/get-kinopoisk-image/1773646/a12b-34cd/300x450",
            AVATAR => return poster_response("200 OK\r\nContent-Type: image/jpeg", &jpeg).await,
            _ => panic!("unexpected poster route"),
        };
        poster_response(&format!("302 Found\r\nLocation: {location}"), &[]).await
    })
    .await
    .unwrap();
    assert_eq!(
        visited,
        ["kp_preview", "kp_full", "kp_iphone", "kp_avatars"]
    );
    assert_eq!(bytes, jpeg);
}

#[test]
fn relative_locations_cannot_change_ids_or_hide_an_unsafe_path() {
    for location in [
        "/images/posters/kp/302.jpg",
        "/images/posters/../posters/kp/301.jpg",
        "/images/posters/%2e%2e/posters/kp/301.jpg",
        "/images/posters/kp/301.jpg?next=https://example.com/",
        "//st.kp.yandex.net:444/images/film_big/301.jpg",
        "//st.kp.yandex.net@example.com/images/film_big/301.jpg",
        "//st.kp.yandex.net/images/film_big/302.jpg",
        "//st.kp.yandex.net/images/film_big/301.jpg#extra",
        r"//st.kp.yandex.net\images\film_big\301.jpg",
        "///st.kp.yandex.net/images/film_big/301.jpg",
        "//avatars.mds.yandex.net/get-kinopoisk-image/1/../abc/360",
        "/api/v2.2/films/301",
    ] {
        assert_eq!(redirect(PREVIEW, location, Some("301")), None);
    }
    assert_eq!(redirect(AVATAR, DIRECT, None), None);
}

#[tokio::test]
async fn invalid_content_at_both_api_sizes_can_still_use_the_known_thumbnail() {
    let jpeg = bitmap(ImageFormat::Jpeg);
    let mut visited = Vec::new();
    let bytes = download(
        Provider::Kinopoisk,
        PREVIEW,
        jpeg.len() + 5,
        async |target| {
            visited.push(target.to_string());
            match target.as_str() {
                PREVIEW => poster_response("200 OK\r\nContent-Type: text/html", b"<html>").await,
                FULL => poster_response("200 OK\r\nContent-Type: image/jpeg", b"bogus").await,
                DIRECT => poster_response("200 OK\r\nContent-Type: image/jpeg", &jpeg).await,
                _ => panic!("unexpected poster route"),
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(visited, [PREVIEW, FULL, DIRECT]);
    assert_eq!(bytes, jpeg);
}

#[tokio::test]
async fn bad_jpeg_header_and_oversized_full_image_reach_the_smaller_thumbnail() {
    let jpeg = bitmap(ImageFormat::Jpeg);
    let mut large = Cursor::new(Vec::new());
    image::RgbImage::new(10, 2049)
        .write_to(&mut large, ImageFormat::Png)
        .unwrap();
    let mut visited = Vec::new();
    let bytes = download(Provider::Kinopoisk, PREVIEW, 32_768, async |target| {
        visited.push(target.to_string());
        match target.as_str() {
            PREVIEW => poster_response("200 OK\r\nContent-Type: image/jpeg", b"\xff\xd8\xff").await,
            FULL => poster_response("200 OK\r\nContent-Type: image/png", large.get_ref()).await,
            DIRECT => poster_response("200 OK\r\nContent-Type: image/jpeg", &jpeg).await,
            _ => panic!("unexpected poster route"),
        }
    })
    .await
    .unwrap();
    assert_eq!(visited, [PREVIEW, FULL, DIRECT]);
    assert_eq!(bytes, jpeg);
}

#[tokio::test]
async fn oversized_full_size_header_still_allows_the_thumbnail_within_the_byte_budget() {
    let jpeg = bitmap(ImageFormat::Jpeg);
    let too_large = vec![0u8; jpeg.len() + 1];
    let bytes = download(Provider::Kinopoisk, FULL, jpeg.len(), async |target| {
        let payload = match target.as_str() {
            FULL => &too_large,
            DIRECT => &jpeg,
            _ => panic!("unexpected poster route"),
        };
        poster_response("200 OK\r\nContent-Type: image/jpeg", payload).await
    })
    .await
    .unwrap();
    assert_eq!(bytes, jpeg);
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
        assert!(reason.message.contains(&header[..3]));
        assert_eq!(
            reason.pause,
            header
                .contains("Retry-After")
                .then(|| std::time::Duration::from_secs(60))
        );
        assert!(!reason.message.contains("private"));
    }
    let reason = download(Provider::Kinopoisk, FULL, 2048, async |_| {
        Err(format!("{FULL}?private=yes"))
    })
    .await
    .unwrap_err();
    assert_eq!(reason.message, Failure::Connection.reason());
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
        assert_eq!(reason.message, Failure::Format.reason());
    }
    let mut calls = 0;
    let reason = download(Provider::Kinopoisk, PREVIEW, png.len() - 1, async |_| {
        calls += 1;
        poster_response("200 OK\r\nContent-Type: application/octet-stream", &png).await
    })
    .await
    .unwrap_err();
    assert_eq!(reason.message, Failure::Size.reason());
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
    assert_eq!(error.message, invalid_address());
    assert_eq!(calls, 1);
}
