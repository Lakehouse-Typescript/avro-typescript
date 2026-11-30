# Local development

Use Node.js 22.15.0 or later.

```sh
npm ci
npm test
```

## Build and install locally

Run `npm pack` in this checkout. It builds the package and writes `avro-typescript-0.1.0-rc.1.tgz`. From another project, install that file with your package manager.

```sh
npm install /path/to/avro-typescript-0.1.0-rc.1.tgz
# or
yarn add /path/to/avro-typescript-0.1.0-rc.1.tgz
```

## Verify the archive

Run the same package checks as CI from this checkout.

```sh
npx playwright-core install chromium
npm pack
npm run test:package -- ./avro-typescript-0.1.0-rc.1.tgz
```

CI runs the Node test suite on Node.js 22, 24, and 26. A separate job installs the archive into a clean project, checks the public TypeScript types, and exercises the package in Chromium and a module worker. Version tags produce an archive and SHA-256 checksum.

The Avro engine was ported from `iceberg-typescript` at `c39b5d4f7b5dea20864b88d28ba221e8407f1ed0`. Port relevant fixes from that project and verify them here using the standalone API. Start with the [Avro spec](https://avro.apache.org/docs/1.12.0/specification/) for format and schema behavior.
