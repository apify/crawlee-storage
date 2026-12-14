# Changelog

All notable changes to this project will be documented in this file.

<!-- git-cliff-unreleased-start -->
## 0.2.3 - **not yet released**

### ⚡ Performance

- Keep an ordered index of pending requests in the request queue ([#84](https://github.com/apify/crawlee-storage/pull/84)) ([5abea7f](https://github.com/apify/crawlee-storage/commit/5abea7f802378ee930058e0f1ae97341a80e9e46)) by [@vladfrangu](https://github.com/vladfrangu)
- Read request files concurrently when opening a request queue ([#85](https://github.com/apify/crawlee-storage/pull/85)) ([24c600c](https://github.com/apify/crawlee-storage/commit/24c600c10e35f2d20094ef8d4f78bc143a935262)) by [@vladfrangu](https://github.com/vladfrangu)


<!-- git-cliff-unreleased-end -->
## [0.2.2](https://github.com/apify/crawlee-storage/releases/tag/v0.2.2) (2026-09-17)

### 🚀 Features

- Prolong individual request queue locks ([#74](https://github.com/apify/crawlee-storage/pull/74)) ([d528cfd](https://github.com/apify/crawlee-storage/commit/d528cfdf8412f8b4d8809099bcc78560596c8681)) by [@atirna](https://github.com/atirna)


## [0.2.1](https://github.com/apify/crawlee-storage/releases/tag/v0.2.1) (2026-09-15)

### 🚀 Features

- Allow storing the filename in key-value store item metadata to override the default one ([#78](https://github.com/apify/crawlee-storage/pull/78)) ([1373316](https://github.com/apify/crawlee-storage/commit/13733161a3b6ecacdbc4255d334b632ede9b40cf)) by [@janbuchar](https://github.com/janbuchar)
- **kvs:** Implement adopting sidecar-less files on open ([#79](https://github.com/apify/crawlee-storage/pull/79)) ([e44c55f](https://github.com/apify/crawlee-storage/commit/e44c55ffbd7a8f0111a01411dbf71ee3f109557e)) by [@janbuchar](https://github.com/janbuchar)

### 🐛 Bug Fixes

- Do not check existence in get_public_url ([#75](https://github.com/apify/crawlee-storage/pull/75)) ([730d905](https://github.com/apify/crawlee-storage/commit/730d905b86388c08f131c2fede6fb329015c06a0)) by [@janbuchar](https://github.com/janbuchar)
- Fix ordering after key decoding in KeyValueStore ([#77](https://github.com/apify/crawlee-storage/pull/77)) ([dbaf891](https://github.com/apify/crawlee-storage/commit/dbaf89101c8a8a36e9f856ca209b232074d6590e)) by [@janbuchar](https://github.com/janbuchar)


## [0.2.0](https://github.com/apify/crawlee-storage/releases/tag/v0.2.0) (2026-08-27)

### 🚀 Features

- Fake clock support for testing ([#41](https://github.com/apify/crawlee-storage/pull/41)) ([0b9a28f](https://github.com/apify/crawlee-storage/commit/0b9a28ffd3df21a92ade9a6e597a9aeac2e2a4bf)) by [@janbuchar](https://github.com/janbuchar)
- Return native Date from JS bindings ([#49](https://github.com/apify/crawlee-storage/pull/49)) ([6c66ebf](https://github.com/apify/crawlee-storage/commit/6c66ebf4623f622f4f96d76543fa9524afbcbce9)) by [@janbuchar](https://github.com/janbuchar)
- Add `prefix` option to KVS listKeys, flip assumeSoleOwner default ([#56](https://github.com/apify/crawlee-storage/pull/56)) ([01f8157](https://github.com/apify/crawlee-storage/commit/01f81576f30c14e2d151606e9fef315b5a3401c4)) by [@janbuchar](https://github.com/janbuchar)
- [**breaking**] Replace require_record_metadata flag with a higher-level resolveValue method ([#60](https://github.com/apify/crawlee-storage/pull/60)) ([0930389](https://github.com/apify/crawlee-storage/commit/09303899f4d8e29c65393619613286add934864a)) by [@janbuchar](https://github.com/janbuchar)
- GetPublicUrl checks for existence, listKeys validates exclusiveStartKey ([#61](https://github.com/apify/crawlee-storage/pull/61)) ([4e6d32f](https://github.com/apify/crawlee-storage/commit/4e6d32f7038846943f0d737d06fbcaa49521a245)) by [@janbuchar](https://github.com/janbuchar)
- Add option to include selected bare files in listKeys output ([#69](https://github.com/apify/crawlee-storage/pull/69)) ([b64a6ba](https://github.com/apify/crawlee-storage/commit/b64a6bacab03b945c97ff5f5af8dcc200d191000)) by [@janbuchar](https://github.com/janbuchar)
- **node:** Publish prebuilt binaries for more targets ([#72](https://github.com/apify/crawlee-storage/pull/72)) ([26d835d](https://github.com/apify/crawlee-storage/commit/26d835d8661bdd93faec6a56a2625f760b28a823)) by [@Pijukatel](https://github.com/Pijukatel), closes [#71](https://github.com/apify/crawlee-storage/issues/71)

### 🐛 Bug Fixes

- Prevent concurrent open() calls from clobbering request queue locks ([#42](https://github.com/apify/crawlee-storage/pull/42)) ([3de01ee](https://github.com/apify/crawlee-storage/commit/3de01ee434b0fd4687c0e6ff7787d0ed4d50849f)) by [@janbuchar](https://github.com/janbuchar)
- Fix re-insertion of handled requests ([#43](https://github.com/apify/crawlee-storage/pull/43)) ([e9ad141](https://github.com/apify/crawlee-storage/commit/e9ad141f09193b0c7edd591031139fd238d077c6)) by [@janbuchar](https://github.com/janbuchar)
- Improve Python types ([#50](https://github.com/apify/crawlee-storage/pull/50)) ([339f765](https://github.com/apify/crawlee-storage/commit/339f765752d39f34ee51255c98099503be8d269b)) by [@janbuchar](https://github.com/janbuchar)
- Fix node tests and run more checks in CI ([#51](https://github.com/apify/crawlee-storage/pull/51)) ([5e32037](https://github.com/apify/crawlee-storage/commit/5e320370e38deb38c4fb8da9bf4e504d86911232)) by [@janbuchar](https://github.com/janbuchar)
- **ci:** Fix postbuild npm script ([#52](https://github.com/apify/crawlee-storage/pull/52)) ([46447b7](https://github.com/apify/crawlee-storage/commit/46447b752aa139514cf6fcf254def1932a7d1dc7)) by [@janbuchar](https://github.com/janbuchar)
- Reduce the amount of nullable fields in the public API ([#53](https://github.com/apify/crawlee-storage/pull/53)) ([96742e1](https://github.com/apify/crawlee-storage/commit/96742e1e627cb1bfca213728abf74d70cb33d81d)) by [@janbuchar](https://github.com/janbuchar)
- Improve handling of bare KeyValueStore records ([#58](https://github.com/apify/crawlee-storage/pull/58)) ([73be116](https://github.com/apify/crawlee-storage/commit/73be1160e1640754aa86a7afdb034aa41fb34344)) by [@janbuchar](https://github.com/janbuchar)
- Re-add accidentally deleted KeyValueStore.delete_value method in Python binding ([#62](https://github.com/apify/crawlee-storage/pull/62)) ([593ccb4](https://github.com/apify/crawlee-storage/commit/593ccb4a4c313ba10a91462b55facc0eff96d22a)) by [@janbuchar](https://github.com/janbuchar)

### 🚜 Refactor

- [**breaking**] Assume_sole_owner flag -&gt; request_queue_access enum ([#68](https://github.com/apify/crawlee-storage/pull/68)) ([5b03441](https://github.com/apify/crawlee-storage/commit/5b03441a7f1aa7d34e6cd01e675b58c40bf15c0a)) by [@janbuchar](https://github.com/janbuchar)
- [**breaking**] Make public interface more consistent and idiomatic ([#70](https://github.com/apify/crawlee-storage/pull/70)) ([a0dfa25](https://github.com/apify/crawlee-storage/commit/a0dfa25757500d7a298a3a34fe5445ce61a7e4ac)) by [@janbuchar](https://github.com/janbuchar)


# Changelog

All notable changes to this project will be documented in this file.