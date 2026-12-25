# The console

The page an operator works from (§40, `docs/17-console.md`): hosts waiting to
be adopted, the quarantine queue, cameras and their state, segments arriving,
live view.

```sh
npm install
npm run gen               # ts/gen from ../proto, with protoc-gen-es from node_modules
npm run check             # tsc
npm test                  # the pages in headless Chromium over APIs the tests answer: test/console.mjs,
                          #   test/navigate.mjs, test/export-parts.mjs, and test/sei.mjs (needs ffmpeg,
                          #   ffprobe and `npx playwright install chromium`)
npm run dev               # http://localhost:5173, against a server named by
                          #   VITE_TENANT_ADDR / VITE_CLUSTER_ADDR (http://localhost:7402 / :7403)
npm run build             # ../web/console/dist, which the control plane embeds and
                          #   serves at the root of its tenant HTTP listener (§40.4)

npm run sandbox:build     # the control plane compiled into the page (public/app.wasm)
npm run dev               # then http://localhost:5173/?sandbox
npm run test:sandbox      # headless Chromium through every page, and a camera that records
npm run build:sandbox     # dist/, the page with the sandbox in it, for a static host
node test/export.mjs      # the export's joining of laminae, against recordings ffmpeg makes
                          #   (needs ffmpeg, ffprobe and Chromium as above)
node test/sei.mjs         # the relay's timing SEI read as the live view reads it (§39.4)

BASE=https://cp:7402 TENANT_PW=… CLUSTER_PW=… node test/server.mjs
                          # the same walk against a deployment (§40.4); ADOPT=1 adopts
                          #   what waits, a producer for SET
```

`npm run build` is what the Dockerfile and `deploy/deb/build.sh` run before
`go build`; a binary built without it serves a line saying so where the
console would be.

payday's TypeScript package is `@lesomnus/payday` from npm. The payday
`go.mod` pins holds it to a floor (`go tool pd versions .`), and
`go tool pd upgrade` moves it there when it is below; above it, it is
Renovate's.
