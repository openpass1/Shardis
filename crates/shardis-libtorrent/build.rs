use std::{env, path::PathBuf};

fn main() {
    println!("cargo:rerun-if-env-changed=LT_PREFIX");
    println!("cargo:rerun-if-changed=src");
    let mut build = cc::Build::new();
    build
        .cpp(true)
        .std("c++17")
        .files(["src/native.cpp", "src/disk.cpp"]);
    if cfg!(feature = "engine-lab") {
        build.define("SHARDIS_ENGINE_LAB", None);
    }
    let windows = env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows");
    let prefix = env::var_os("LT_PREFIX").map(PathBuf::from);
    if let Some(prefix) = &prefix {
        let header = prefix.join("include/libtorrent/version.hpp");
        println!("cargo:rerun-if-changed={}", header.display());
        let header = std::fs::read_to_string(header).expect("Missing libtorrent headers");
        let version = header
            .lines()
            .find_map(|line| {
                line.trim()
                    .strip_prefix("#define LIBTORRENT_VERSION \"")?
                    .strip_suffix('"')
            })
            .expect("Missing libtorrent version");
        println!("cargo:rustc-env=SHARDIS_LT_HEADER_VERSION={version}");
        // Windows shipping builds always require the reviewed patch level.
        let candidate = version == "2.1.3.0";
        let baseline = cfg!(feature = "engine-lab") && version == "2.0.16.0";
        assert!(
            candidate || baseline || (!windows && version.starts_with("2.0.")),
            "Rebuild libtorrent with ./native/prepare.ps1 -Root <new directory>"
        );
        if candidate {
            let exports = if windows {
                prefix.join("share/libtorrent/shardis-abi.txt")
            } else {
                prefix.join("lib/x86_64-linux-gnu/cmake/LibtorrentRasterbar/LibtorrentRasterbarTargets.cmake")
            };
            println!("cargo:rerun-if-changed={}", exports.display());
            let exports = std::fs::read_to_string(exports)
                .expect("Missing Shardis libtorrent build configuration");
            for expected in [
                "TORRENT_ABI_VERSION=2",
                "TORRENT_USE_RTC=0",
                "TORRENT_USE_LIBCRYPTO",
            ] {
                assert!(
                    exports.split([';', '"', '\\']).any(|flag| flag == expected),
                    "Incompatible libtorrent, expected {expected}"
                );
            }
            // Mirror the public CMake definitions in the pinned vcpkg port.
            // These change public C++ layouts. Do not pass them to 2.0.
            build
                .define("TORRENT_ABI_VERSION", "2")
                .define("TORRENT_USE_RTC", "0")
                .define("BOOST_SYSTEM_USE_UTF8", None);
            for flag in [
                "OPENSSL_NO_SSL3",
                "OPENSSL_NO_TLS1",
                "OPENSSL_NO_TLS1_1",
                "OPENSSL_NO_DTLS1",
            ] {
                build.define(flag, None);
            }
        }
    }
    if windows {
        let prefix = prefix.expect("Run ./native/prepare.ps1 before building Shardis");
        println!(
            "cargo:rerun-if-changed={}",
            prefix.join("lib/torrent-rasterbar.lib").display()
        );
        build
            .include(prefix.join("include"))
            .flag("/EHsc")
            .flag("/bigobj")
            .flag("/utf-8")
            .flag("/Zc:__cplusplus")
            .define("NOMINMAX", None)
            .define("WIN32_LEAN_AND_MEAN", None)
            .define("_WIN32_WINNT", "0x0A00")
            .define("BOOST_ALL_NO_LIB", None)
            .define("NDEBUG", None)
            .define("_ITERATOR_DEBUG_LEVEL", "0");
        println!(
            "cargo:rustc-link-search=native={}",
            prefix.join("lib").display()
        );
    } else if let Some(prefix) = prefix {
        // Local Debian development installation outside /usr.
        build
            .include(prefix.join("include"))
            .define("TORRENT_LINKING_SHARED", None);
        println!(
            "cargo:rustc-link-search=native={}",
            prefix.join("lib/x86_64-linux-gnu").display()
        );
    } else {
        let lib = pkg_config::Config::new()
            .range_version("2.0.11".."2.1")
            .cargo_metadata(false)
            .probe("libtorrent-rasterbar")
            .expect("Install libtorrent-rasterbar-dev 2.0.x and pkg-config");
        build.includes(lib.include_paths);
        for path in lib.link_paths {
            println!("cargo:rustc-link-search=native={}", path.display());
        }
        for (name, value) in lib.defines {
            build.define(&name, value.as_deref());
        }
    }

    for flag in [
        "BOOST_ASIO_ENABLE_CANCELIO",
        "BOOST_ASIO_NO_DEPRECATED",
        "TORRENT_USE_OPENSSL",
        "TORRENT_USE_LIBCRYPTO",
        "TORRENT_SSL_PEERS",
        "OPENSSL_NO_SSL2",
    ] {
        build.define(flag, None);
    }
    build.compile("shardis_lt");
    if windows {
        for name in ["torrent-rasterbar", "libssl", "libcrypto"] {
            println!("cargo:rustc-link-lib=static={name}");
        }
        for name in [
            "bcrypt", "mswsock", "ws2_32", "iphlpapi", "crypt32", "advapi32", "user32", "gdi32",
            "ncrypt",
        ] {
            println!("cargo:rustc-link-lib={name}");
        }
    } else {
        for name in ["torrent-rasterbar", "ssl", "crypto"] {
            println!("cargo:rustc-link-lib={name}");
        }
    }
}
