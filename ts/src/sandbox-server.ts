/**
 * Shale's sandbox server, as a page starts one: `start({ server })`.
 *
 * It is the only file here that says which server that is. What the worker and
 * the module owe the page is in payday's docs/conformance.md.
 *
 * @module
 */

import type { Server } from '@lesomnus/payday/sandbox'

// With `?worker&url`, which Vite answers with the URL of the worker built, its
// imports bundled, in `vite build` as on the dev server. `new URL('./sandbox-worker.ts',
// import.meta.url)` is an asset to `vite build`: the file's own TypeScript,
// inlined, and a worker that fails at once.
import worker from './sandbox-worker.ts?worker&url'

export const server: Server = {
	// Which sandbox of the origin this is: every dev server is
	// `localhost:5173`, so another app's sandbox may be on this one's origin.
	name: 'shale',

	worker,

	// What `npm run sandbox:build` writes into `public/`, which Vite serves at
	// its base. The module's URL is given no hash: a rebuilt module is noticed
	// by asking this URL again.
	url: import.meta.env.BASE_URL + 'app.wasm',

	// The JS half of the Go runtime.
	wasmExec: import.meta.env.BASE_URL + 'wasm_exec.js',
}
