// test/export-parts.mjs: the Playback page's export across a change of the
// encoder (§40), in headless Chromium: the page itself, with its APIs and a
// Storage Node answered here, over two recordings ffmpeg makes, of different
// picture sizes. The page must stay, say why, and offer the two sides, and
// each must download -- where the Control Plane exports, and where the page
// joins the file itself. Then over a producer's restart, whose first part is
// an incomplete lamina that ends inside a fragment: one file, with that part.
//
//   node test/export-parts.mjs
//
// Needs ffmpeg and ffprobe on PATH and `npx playwright install chromium`.
import { execFileSync } from 'node:child_process'
import { mkdirSync, readFileSync } from 'node:fs'
import { join as path } from 'node:path'
import { chromium } from 'playwright'
import { createServer } from 'vite'

const OUT = process.env.OUT ?? 'test/shots-export'
mkdirSync(OUT, { recursive: true })

let failed = 0
function check(what, ok, detail = '') {
	console.log(`${ok ? 'ok  ' : 'FAIL'} ${what}${detail === '' ? '' : `: ${detail}`}`)
	if (!ok) failed++
}

const MINUTE = 60_000
const T0 = Math.floor(Date.now() / 1000) * 1000 - 10 * MINUTE
const change = T0 + 2 * MINUTE
const laminae = [
	{ id: 1, name: 'side-a.mp4', size: '320x180', start: T0 },
	{ id: 2, name: 'side-b.mp4', size: '640x360', start: change },
].map((l) => {
	const file = path(OUT, l.name)
	execFileSync('ffmpeg', ['-loglevel', 'error', '-y', '-f', 'lavfi', '-i', `testsrc2=size=${l.size}:rate=10`, '-t', '120', '-c:v', 'libx264', '-preset', 'ultrafast', '-profile:v', 'baseline', '-pix_fmt', 'yuv420p', '-g', '10', '-movflags', '+frag_keyframe+empty_moov+default_base_moof', file])
	return { ...l, bytes: readFileSync(file) }
})

// A camera of one encoder whose producer died and came back: a lamina, 20 s of
// one cut inside its next fragment, and the next. What the timeline says of
// the incomplete one's end is a guess, here one that runs over the next.
const same = laminae[0].bytes
const fragments = []
for (let at = 0; at + 8 <= same.length; at += same.readUInt32BE(at)) if (same.toString('latin1', at + 4, at + 8) === 'moof') fragments.push(at)
const restarted = [
	{ id: 3, name: 'whole.mp4', start: T0 - 40_000, bytes: same },
	{ id: 4, name: 'cut.mp4', start: T0 + 90_000, bytes: same.subarray(0, fragments[21] - 100), incomplete: true, endedEstimated: true },
	{ id: 5, name: 'after.mp4', start: T0 + 130_000, bytes: same },
]
let stored = laminae

const id = (n) => Buffer.alloc(16, n).toString('base64')
const iso = (ms) => new Date(ms).toISOString()
const source = { id: id(9), alias: 'door', ordinal: 0, set: { id: id(8) } }
/** Whether the Control Plane exports, and what it was asked. */
let exporting = true
const exports = []
const urls = []
const answers = {
	'/session/ways': () => ({ password: true, sso: false }),
	'/session': () => ({ who: '@acme/admin', identity: 'test', sso: false, operator: false }),
	'/shale.SetService/Get': () => ({ id: id(8), alias: 'gate' }),
	'/shale.SetService/List': () => ({ items: [{ id: id(8), alias: 'gate' }] }),
	'/shale.SetService/Live': () => ({ sources: [] }),
	'/shale.SourceService/List': () => ({ items: [source] }),
	'/shale.LaminaService/Timeline': () => ({
		sources: [{ sourceId: id(9), laminae: stored.map((l) => ({ laminaId: id(l.id), dateStarted: iso(l.start), dateEnded: iso(l.start + 2 * MINUTE), size: `${l.bytes.length}`, url: `http://node.test/${l.name}`, state: 'READ_STATE_AVAILABLE', incomplete: l.incomplete, endedEstimated: l.endedEstimated })) }],
	}),
	'/shale.LaminaService/Export': (body) => {
		if (!exporting) return undefined
		exports.push([Date.parse(body.dateFrom), Date.parse(body.dateTo)])
		return { url: `/exports/recording.mp4?token=${exports.length}`, dateExpired: iso(Date.now() + MINUTE) }
	},
}

const vite = await createServer({ server: { port: 0, host: '127.0.0.1' }, logLevel: 'error' })
await vite.listen()
const base = `http://127.0.0.1:${vite.httpServer.address().port}`
const browser = await chromium.launch()
const page = await browser.newPage({ viewport: { width: 1280, height: 900 }, acceptDownloads: true })
page.on('pageerror', (e) => check('no page error', false, String(e)))
await page.route('http://node.test/**', (route) => {
	const l = stored.find((x) => route.request().url().includes(x.name))
	const cors = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Range' }
	if (l === undefined || route.request().method() !== 'GET') return route.fulfill({ status: 204, headers: cors })
	const [, from, to] = route.request().headers().range.match(/^bytes=(\d+)-(\d+)$/)
	return route.fulfill({ status: 206, headers: cors, body: l.bytes.subarray(Number(from), Number(to) + 1) })
})
await page.route(
	(u) => u.origin === base && (u.pathname.startsWith('/shale.') || u.pathname.startsWith('/session') || u.pathname.startsWith('/exports/')),
	(route) => {
		const u = new URL(route.request().url())
		if (u.pathname === '/exports/recording.mp4') {
			const [from, to] = exports[Number(u.searchParams.get('token')) - 1]
			const asks = u.searchParams.get('check') === '1'
			urls.push({ from, to, asks })
			if (from < change && to > change) {
				const said = { error: 'encoder_changed', message: '', changes: [iso(change)], parts: [{ from: iso(from), to: iso(change) }, { from: iso(change), to: iso(to) }] }
				return route.fulfill({ status: 422, contentType: 'application/json', body: JSON.stringify(said) })
			}
			if (asks) return route.fulfill({ status: 204 })
			return route.fulfill({ contentType: 'video/mp4', headers: { 'Content-Disposition': 'attachment; filename="door.mp4"' }, body: 'a file' })
		}
		const answer = answers[u.pathname]?.(route.request().postDataJSON?.() ?? {})
		if (answer !== undefined) return route.fulfill({ json: answer })
		const code = u.pathname.endsWith('/Export') ? 'failed_precondition' : 'unimplemented'
		return route.fulfill({ status: 400, json: { code, message: 'not here' } })
	},
)

await page.goto(`${base}/#/playback/${Buffer.alloc(16, 8).toString('hex')}`)
await page.waitForSelector('.axis rect.lamina', { timeout: 30_000 })
await page.selectOption('select[aria-label=span]', { label: '15 min' })
const axis = page.locator('.axis svg')
/** mark picks a moment `ago` ms back on the axis and marks it. */
async function mark(ago, button) {
	const box = await axis.boundingBox()
	const before = await page.locator('.deck .under .mono').textContent()
	await axis.click({ position: { x: box.width * (1 - ago / (15 * MINUTE)), y: box.height / 2 } })
	await page.waitForFunction((b) => document.querySelector('.deck .under .mono').textContent !== b, before, { timeout: 30_000 })
	await page.waitForTimeout(500)
	await page.click(`button:has-text("${button}")`)
}
await mark(9 * MINUTE, 'mark start')
await mark(7 * MINUTE, 'mark end')

const offered = page.locator('.parts button')
for (const by of ['the Control Plane', 'the page']) {
	exporting = by === 'the Control Plane'
	await page.click('button:has-text("download MP4")')
	await offered.first().waitFor({ timeout: 30_000 })
	const labels = await offered.allTextContents()
	const at = await page.evaluate((ms) => new Date(ms).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit' }), change)
	check(`${by}: offers up to the change and from it`, labels.length === 2 && labels[0].startsWith('up to ') && labels[1].startsWith('from ') && labels.every((v) => v.endsWith(at)), labels.join('|'))
	check(`${by}: the page stays`, page.url().startsWith(`${base}/#/playback/`))
	await page.screenshot({ path: `${OUT}/export-parts.png`, fullPage: true })
	for (const [i, size] of ['320,180', '640,360'].entries()) {
		const [download] = await Promise.all([page.waitForEvent('download', { timeout: 30_000 }), offered.nth(i).click()])
		check(`${by}: "${labels[i]}" downloads`, (await download.failure()) === null, download.suggestedFilename())
		if (!exporting) {
			const file = path(OUT, `part-${i}.mp4`)
			await download.saveAs(file)
			const is = execFileSync('ffprobe', ['-v', 'error', '-show_entries', 'stream=width,height', '-of', 'csv=p=0', file]).toString().trim()
			check(`${by}: "${labels[i]}" is its side of the change`, is === size, is)
		}
		check(`${by}: both sides are still offered`, (await offered.count()) === 2 && (await offered.nth(1 - i).isEnabled()))
	}
}
check('the Control Plane was sent to no refusal', urls.filter((u) => !u.asks).every((u) => u.to <= change || u.from >= change) && urls.filter((u) => !u.asks).length === 2, JSON.stringify(urls.map((u) => u.asks)))

{
	exporting = false
	stored = restarted
	const [download] = await Promise.all([page.waitForEvent('download', { timeout: 30_000 }), page.click('button:has-text("download MP4")')])
	check('a restart: downloads as one file', (await download.failure()) === null && (await offered.count()) === 0)
	const file = path(OUT, 'restart.mp4')
	await download.saveAs(file)
	const times = execFileSync('ffprobe', ['-v', 'error', '-select_streams', 'v', '-show_entries', 'packet=dts_time', '-of', 'csv=p=0', file]).toString().trim().split('\n').map(parseFloat)
	const gaps = times.flatMap((t, i) => (i > 0 && t - times[i - 1] > 1 ? [{ i, step: t - times[i - 1] }] : []))
	// The cut lamina's 21 fragments begin at 0 s; the last, torn, is not there.
	check('a restart: the gaps are where nothing was recorded', gaps.length === 2 && Math.abs(gaps[0].step - 10.1) < 0.01 && Math.abs(gaps[1].step - 20.1) < 0.01, JSON.stringify(gaps))
	check('a restart: with the pictures from before it', gaps.length === 2 && gaps[1].i - gaps[0].i === 200, JSON.stringify(gaps))
	const said = execFileSync('ffmpeg', ['-nostdin', '-v', 'error', '-xerror', '-i', file, '-f', 'null', '-'], { stdio: ['ignore', 'pipe', 'pipe'] }).toString()
	check('a restart: decodes cleanly', said === '', said)

	stored = [restarted[1]]
	const [alone] = await Promise.all([page.waitForEvent('download', { timeout: 30_000 }), page.click('button:has-text("download MP4")')])
	check('a restart: the cut part alone downloads', (await alone.failure()) === null)
}

await browser.close()
await vite.close()
console.log(failed === 0 ? 'all passed' : `${failed} failed`)
process.exit(failed === 0 ? 0 : 1)
