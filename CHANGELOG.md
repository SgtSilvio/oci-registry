# Changelog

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
