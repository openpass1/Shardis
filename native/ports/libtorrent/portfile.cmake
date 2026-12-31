# Keep ABI 2 and RTC settings in sync with shardis-libtorrent/build.rs.
vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO arvidn/libtorrent
    REF "v${VERSION}"
    SHA512 a4bd10db8d3b23609329bd473543e8e6175dcfdf45083a12e3b42c9ff10d59d1939cb91e8bf680f58bb9d90cb366d5bb9f3cbf1a6a0675d0fc1b9d46ac0f815b
)
vcpkg_from_github(
    OUT_SOURCE_PATH SIGNAL_PATH
    REPO arvidn/try_signal
    REF 105cce59972f925a33aa6b1c3109e4cd3caf583d
    SHA512 4a0090755831e0e4a1930817345fa5934144421d9a9d710fe8ed3712233fa2fa037fc0e0d4f88b7cc8fb1bc05fe2d55372af1ff47d6fbf5208e03f45f2a424e4
)
file(COPY "${SIGNAL_PATH}/" DESTINATION "${SOURCE_PATH}/deps/try_signal")
vcpkg_cmake_configure(SOURCE_PATH "${SOURCE_PATH}"
    OPTIONS -Ddeprecated-functions=ON -Dwebtorrent=OFF -Di2p=ON
        -Dstatic_runtime=OFF -DOPENSSL_USE_STATIC_LIBS=ON)
vcpkg_cmake_install()
# Preserve the actual public definitions for the Rust build script before
# vcpkg relocates the CMake import files. Header versions alone do not
# distinguish ABI 100 or a WebRTC-enabled build from this configuration.
file(STRINGS "${CURRENT_PACKAGES_DIR}/lib/cmake/LibtorrentRasterbar/LibtorrentRasterbarTargets.cmake"
    definitions REGEX "INTERFACE_COMPILE_DEFINITIONS")
file(WRITE "${CURRENT_PACKAGES_DIR}/share/${PORT}/shardis-abi.txt" "${definitions}\n")
vcpkg_cmake_config_fixup(PACKAGE_NAME LibtorrentRasterbar CONFIG_PATH lib/cmake/LibtorrentRasterbar)
vcpkg_fixup_pkgconfig()
vcpkg_install_copyright(FILE_LIST "${SOURCE_PATH}/LICENSE" "${SIGNAL_PATH}/LICENSE")
