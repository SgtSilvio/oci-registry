# Changelog

## 0.8.0

_2026-12-31_

### 🌟 Features
- Added support for tag query parameters when pushing an OCI manifest (`/v2/<name>/manifests/<digest>?tag=1&tag=2&tag=3`, `end-7b` in OCI distribution specification)
- Added support for tag list API (`/v2/<name>/tags/list?[n=<integer>]&[last=<tagName>]`, `end8-a` and `end8-b` in OCI distribution specification)

### ✨ Improvements
- Improved blob mounting:
  - Mounting a blob always checks first if blob already exists in own repository, mounting from a different repository is optional
  - Made `from` query parameter optional when mounting a blob: if absent, respond created if exists else create upload
- Added repository name validation according to the OCI distribution specification
- Added tag validation according to the OCI distribution specification
- Improved query parameter decoding
- Improved HTTP byte range parsing according to RFC 9110
  - A HTTP byte range spec with `lastPosition < firstPosition` is not an error but always not satisfiable, now resulting in response code 416 instead of 400

### 🐞 Bug fixes
- Fixed `content-range` header parsing during blob upload

### ℹ️ Miscellaneous
- Updated dependencies
- Removed `commons-codec` dependency
- Downgrade `kotlin-stdlib` to latest 2.0 version as target is still Kotlin 2.0
- Kotlin module name changed from `oci-registry` to `org.sgtsilvio.oci.registry`
- Lowercased `docker-distribution-api-version` header name


## 0.7.0

_2025-10-25_

### ✨ Improvements
- Send `docker-content-digest` header in all cases
  - GET/HEAD/PUT manifest
  - GET/HEAD blob, blob fully uploaded

### ℹ️ Miscellaneous
- Updated dependencies


## 0.6.0

_2025-03-29_

### ℹ️ Miscellaneous
- Updated dependencies


## 0.5.0

_2025-01-19_

### 🌟 Features
- Support push in addition to pull operations

### ℹ️ Miscellaneous
- Updated dependencies


## 0.4.1

_2024-07-28_

### ℹ️ Miscellaneous
- Updated dependencies


## 0.4.0

_2024-03-13_

### 🌟 Features
- Support resumable pull of blobs via range requests

### ℹ️ Miscellaneous
- Updated dependencies


## 0.3.0

_2024-01-20_

### 🌟 Features
- Added `OciRegistryStorage`
  - Allows supporting other storage formats in the future by separating storage and HTTP handler
  - `DistributionRegistryStorage` implements the distribution filesystem driver format


## 0.2.0

_2024-01-20_

### ℹ️ Miscellaneous
- Updated dependencies


## 0.1.0

_2023-09-10_
