# Vendored third-party code

The web UI (`ui/`) contains exactly one third-party file.

- File: `ui/js/vendor/preact-htm.js`
- Package: `htm` 3.1.1 (bundles Preact), member `package/preact/standalone.module.js`, copied byte-for-byte
- Upstream: https://registry.npmjs.org/htm/-/htm-3.1.1.tgz
- Tarball integrity (registry `dist.integrity`, verified before extracting):
  `sha512-983Vyg8NwUE7JkZ6NmOqpCZ+sh1bKv2iYTlUkzlWmA5JD2acKoxd4KVxbMmxX/85mtfdnDmTFoNKcg5DGAvxNQ==`
- File SHA-256: `72284e8e9079c87817145df1110f74e8a2aa040b2fc384922e18dfcb46fc1fd7`
- License: htm is Apache-2.0 (`package.json` `license`, `package/LICENSE` in the tarball); the bundled Preact is MIT
- Exports: `h, html, render, Component, createContext, useState, useReducer, useEffect, useLayoutEffect, useRef, useImperativeHandle, useMemo, useCallback, useContext, useDebugValue, useErrorBoundary`
- No `eval` or `new Function`; loads under `script-src 'self'`.

## How to bump

1. Read `dist.integrity` from `https://registry.npmjs.org/htm/<version>`.
2. Download the tarball into a new empty directory and check its sha512 (base64) against that value before extracting.
3. Extract only `package/preact/standalone.module.js` and copy it over `ui/js/vendor/preact-htm.js`.
4. Update the SHA-256 and version here and `preactHTMSHA256` in `vendor_test.go`.
