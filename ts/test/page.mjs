// test/page.mjs: the console in headless Chromium with its APIs answered by
// the test that opens it, for what a page does when the server is slow,
// refuses, or says something a deployment seldom does. No server, no wasm.
import { mkdirSync } from 'node:fs'
import { chromium } from 'playwright'
import { createServer } from 'vite'

export const SECOND = 1000
export const MINUTE = 60 * SECOND
export const HOUR = 60 * MINUTE

/** id is an identifier as the APIs write one, and hexOf as the address does. */
export const id = (n) => {
	const b = Buffer.alloc(16, 0)
	b.set([0x01, 0xa2, 0xaa, 0xe6]) // Rows made in the same minute begin alike.
	b.writeUInt32BE(n, 12)

	return b.toString('base64')
}
export const hexOf = (v) => {
	const h = Buffer.from(v, 'base64').toString('hex')

	return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`
}
export const iso = (ms) => new Date(ms).toISOString()

/** refuse is an answer that is an error, in Connect's words. */
export const refuse = (code, message = code) => ({ refused: { code, message } })
const STATUS = { unauthenticated: 401, permission_denied: 403, not_found: 404, unavailable: 503, failed_precondition: 400, unimplemented: 501 }

let failed = 0
export function check(what, ok, detail = '') {
	console.log(`${ok ? 'ok  ' : 'FAIL'} ${what}${ok || detail === '' ? '' : `: ${detail}`}`)
	if (!ok) failed++
}
export const failures = () => failed

/** until waits for something to be so, and says whether it came to be. */
export async function until(what, f, within = 15_000) {
	const end = Date.now() + within
	let last
	while (Date.now() < end) {
		try {
			last = await f()
			if (last) break
		} catch (err) {
			last = String(err).slice(0, 200)
		}
		await new Promise((r) => setTimeout(r, 100))
	}
	check(what, last === true, `after ${within / 1000} s: ${JSON.stringify(last)}`)

	return last === true
}

/** The answers every page asks for; a test names the rest, and its own of these. */
const everyone = {
	'/session/ways': () => ({ password: true, sso: false }),
	'/session': () => ({ who: '@acme/admin', identity: 'test', sso: false, operator: false }),
}

export async function start(shots) {
	mkdirSync(shots, { recursive: true })
	const vite = await createServer({ server: { port: 0, host: '127.0.0.1' }, logLevel: 'error' })
	await vite.listen()
	const base = `http://127.0.0.1:${vite.httpServer.address().port}`
	// The tenant listener is the page's origin, and the cluster one the port beside it.
	const cluster = `http://127.0.0.1:${vite.httpServer.address().port + 1}`
	// Two pages of one browser find each other by address.
	const browser = await chromium.launch({
		args: ['--disable-features=WebRtcHideLocalIpsWithMdns'],
		...(process.env.CHROMIUM_EXECUTABLE ? { executablePath: process.env.CHROMIUM_EXECUTABLE } : {}),
	})

	return {
		base,
		browser,
		/**
		 * open is a page over `answers`, by the path of the call: what each
		 * answers, given the request, or a promise of it. `page.asked` holds
		 * every call made.
		 */
		async open(answers, opts = {}) {
			const context = await browser.newContext({ viewport: { width: opts.width ?? 1280, height: 900 }, timezoneId: opts.zone ?? 'Asia/Seoul', locale: 'en-US', acceptDownloads: true })
			const page = await context.newPage()
			page.asked = []
			page.on('pageerror', (e) => check('no page error', false, String(e)))
			page.on('dialog', (d) => void d.accept())
			if (opts.clock === true) await page.clock.install()
			const all = { ...everyone, ...answers }
			await page.route(
				(u) => (u.origin === base || u.origin === cluster) && (u.pathname.startsWith('/shale.') || u.pathname.startsWith('/session')),
				async (route) => {
					const u = new URL(route.request().url())
					const cors = { 'Access-Control-Allow-Origin': base, 'Access-Control-Allow-Credentials': 'true', 'Access-Control-Allow-Headers': '*, content-type, connect-protocol-version, connect-timeout-ms, pd-identity' }
					if (route.request().method() === 'OPTIONS') return route.fulfill({ status: 204, headers: cors })
					let body = {}
					try {
						body = route.request().postDataJSON() ?? {}
					} catch {
						// A stream's envelope: watches are refused below.
					}
					page.asked.push({ path: u.pathname, body })
					const f = all[u.pathname]
					const v = f === undefined ? refuse('unimplemented', `${u.pathname} is not here`) : await f(body, page)
					if (v === null) return route.abort().catch(() => {})
					if (v?.status !== undefined && v.refused === undefined && u.pathname.startsWith('/session')) return route.fulfill({ status: v.status, headers: cors, body: '' })
					if (v?.refused !== undefined) return route.fulfill({ status: STATUS[v.refused.code] ?? 400, headers: cors, json: v.refused }).catch(() => {})

					return route.fulfill({ headers: cors, json: v }).catch(() => {})
				},
			)
			page.shot = (name) => page.screenshot({ path: `${shots}/${name}.png`, fullPage: true })
			page.wide = () => page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)
			page.go = async (hash) => {
				if (!page.url().startsWith(base)) return page.goto(`${base}/#/${hash}`)
				await page.evaluate((h) => (location.hash = `#/${h}`), hash)
			}

			return page
		},
		async close() {
			await browser.close()
			await vite.close()
		},
	}
}
