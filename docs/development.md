# Local development

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use Node.js 22.15.0 or later.

```sh
npm ci
npm test
```

## Build and install locally

Build the package and save the absolute path to its archive. In the same
shell, switch to your application directory and install it with npm or Yarn.

```sh
archive="$PWD/$(npm pack --silent)"
cd /path/to/application
npm install "$archive"
# or
yarn add "$archive"
```

## Verify the archive

Run the same package checks as CI from this checkout.

```sh
npx playwright-core install chromium
archive=$(npm pack --silent)
npm run test:package -- "./$archive"
```

CI runs the Node test suite on Node.js 22, 24, and 26. A separate job installs the archive into a clean project, checks the public TypeScript types, and exercises the package in Chromium and a module worker. Version tags produce an archive and SHA-256 checksum.

The Avro engine was ported from `iceberg-typescript` at `c39b5d4f7b5dea20864b88d28ba221e8407f1ed0`. Port relevant fixes from that project and verify them here using the standalone API. Start with the [Avro spec](https://avro.apache.org/docs/1.12.0/specification/) for format and schema behavior.
