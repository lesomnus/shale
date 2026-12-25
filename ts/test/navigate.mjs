// test/navigate.mjs: getting to a moment on the Playback page (§40.5), in
// headless Chromium, over recordings ffmpeg makes and APIs this test
// answers: one of days ago, one in a gap, one the relay still holds, and the
// same one after a reload, from another page and in another time zone.
//
//   node test/navigate.mjs
//
// Needs ffmpeg on PATH and `npx playwright install chromium`.
import { execFileSync } from 'node:child_process'
import { mkdirSync, readFileSync } from 'node:fs'
import { HOUR, MINUTE, SECOND, check, failures, hexOf, id, iso, start, until } from './page.mjs'

const OUT = process.env.OUT ?? 'test/shots-navigate'
mkdirSync(OUT, { recursive: true })
const DAY = 24 * HOUR
const file = `${OUT}/lamina.mp4`
execFileSync('ffmpeg', ['-loglevel', 'error', '-y', '-f', 'lavfi', '-i', 'testsrc2=size=320x180:rate=10', '-t', '120', '-c:v', 'libx264', '-threads', '2', '-preset', 'ultrafast', '-profile:v', 'baseline', '-pix_fmt', 'yuv420p', '-g', '10', '-movflags', '+frag_keyframe+empty_moov+default_base_moof', file])
const bytes = readFileSync(file)

/**
 * holed is the recording with five seconds missing after its tenth, as a
 * capture that dropped frames leaves one: every later fragment's decode time,
 * and the index's of it, is moved on.
 */
function holed(whole, seconds) {
	const b = Buffer.from(whole)
	let scale = 0
	const later = (at) => b.readBigUInt64BE(at) >= BigInt(10 * scale) && b.writeBigUInt64BE(b.readBigUInt64BE(at) + BigInt(seconds * scale), at)
	const walk = (from, to) => {
		for (let at = from; at + 8 <= to; at += b.readUInt32BE(at)) {
			const kind = b.toString('latin1', at + 4, at + 8)
			if (['moov', 'trak', 'mdia', 'moof', 'traf', 'mfra'].includes(kind)) walk(at + 8, at + b.readUInt32BE(at))
			else if (kind === 'mdhd') scale = b.readUInt32BE(at + (b[at + 8] === 1 ? 28 : 20))
			else if (kind === 'tfdt') later(at + 12)
			else if (kind === 'tfra') for (let i = 0; i < b.readUInt32BE(at + 20); i++) later(at + 24 + i * 19)
		}
	}
	walk(0, b.length)

	return b
}
const hole = holed(bytes, 5)

const NOW = Math.floor(Date.now() / 1000) * 1000
/** What is stored: three days ago for ten minutes, and the last half hour with a gap in it. */
const old = NOW - 3 * DAY
const laminae = [0, 2, 4, 6, 8].map((m) => old + m * MINUTE).concat([30, 28, 26, 24, 22, 20, 18, 16, 14, 12, 6].map((m) => NOW - m * MINUTE))
const dropped = NOW - 2 * DAY
const stored = [{ laminaId: id(99), dateStarted: iso(dropped), dateEnded: iso(dropped + 125 * SECOND), size: `${hole.length}`, url: 'http://node.test/hole', state: 'READ_STATE_AVAILABLE' }].concat(laminae.map((at, i) => ({ laminaId: id(100 + i), dateStarted: iso(at), dateEnded: iso(at + 2 * MINUTE), size: `${bytes.length}`, url: `http://node.test/${i}`, state: 'READ_STATE_AVAILABLE' })))
/** The relay holds the last two minutes. */
const window = NOW - 2 * MINUTE
const SET = id(8)
const camera = { id: id(9), alias: 'door', ordinal: 0, set: { id: SET } }
const other = { id: id(10), alias: 'yard', ordinal: 1, set: { id: SET } }

let hold = 0
const app = await start(OUT)
const cors = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Range', 'Access-Control-Expose-Headers': 'Shale-Recent-Start, Shale-Recent-Seconds' }
async function open(opts) {
	const page = await app.open(
		{
			'/shale.SetService/Get': () => ({ id: SET, alias: 'gate' }),
			'/shale.SetService/List': () => ({ items: [{ id: SET, alias: 'gate' }] }),
			'/shale.SetService/Live': () => ({ sources: [camera, other].map((c) => ({ sourceId: c.id, ordinal: c.ordinal, whepUrl: 'http://relay.test/whep', recentUrl: 'http://relay.test/recent', viewToken: 't', dateExpired: iso(NOW + HOUR) })) }),
			'/shale.SourceService/List': () => ({ items: [camera, other] }),
			'/shale.LaminaService/Timeline': async (b) => {
				await new Promise((r) => setTimeout(r, hold))
				const [from, to] = [Date.parse(b.dateFrom), Date.parse(b.dateTo)]
				if (to - from > DAY) return { refused: { code: 'invalid_argument', message: 'more than a day' } }

				return { sources: [{ sourceId: b.source.id, laminae: stored.filter((l) => Date.parse(l.dateStarted) < to && Date.parse(l.dateEnded) > from) }] }
			},
		},
		opts,
	)
	await page.route('http://node.test/**', (route) => {
		if (route.request().method() !== 'GET') return route.fulfill({ status: 204, headers: cors })
		const [, from, to] = route.request().headers().range.match(/^bytes=(\d+)-(\d+)$/)

		return route.fulfill({ status: 206, headers: cors, body: (route.request().url().endsWith('/hole') ? hole : bytes).subarray(Number(from), Number(to) + 1) })
	})
	await page.route('http://relay.test/recent**', (route) => route.fulfill({ headers: { ...cors, 'Shale-Recent-Start': iso(window), 'Shale-Recent-Seconds': '120' }, contentType: 'video/mp4', body: bytes }))
	await page.route('http://relay.test/whep**', (route) => route.abort())
	/** at is the playhead as the address has it, to the five seconds. */
	page.at = () => page.evaluate(() => Date.parse(new URLSearchParams(location.hash.split('?')[1]).get('at')))
	page.status = () => page.locator('.deck .under .badge').textContent()
	page.plays = () => page.evaluate(async () => {
		const v = document.querySelector('.deck video')
		const t = v.currentTime
		await new Promise((r) => setTimeout(r, 400))

		return !v.paused && v.videoWidth === 320 && v.currentTime > t
	})
	/** click picks a moment on the axis, which shows the last `span`. */
	page.click_ = async (ago, span) => {
		const b = await page.locator('.axis svg').boundingBox()
		await page.locator('.axis svg').click({ position: { x: b.width * (1 - (ago + (Date.now() - NOW)) / span), y: b.height / 2 } })
	}

	return page
}
const near = (a, b, within = 12 * SECOND) => a >= b - within && a <= b + within
const deck = `playback/${hexOf(SET)}/${hexOf(camera.id)}`

let page = await open()
await page.go(`${deck}?span=1h`)
await page.waitForSelector('.axis rect.lamina')

// A gap of a few minutes ago, which the relay no longer holds.
await page.click_(9 * MINUTE, HOUR)
await until('a moment in a gap plays the next recording, and says so', async () => /^nothing at .*; from the next recording$/.test(await page.status()) && (await page.plays()))
await until('which begins six minutes back', async () => near(await page.at(), NOW - 6 * MINUTE, 20 * SECOND))

// What the relay holds, and what comes after the last thing stored.
await page.click_(1 * MINUTE, HOUR)
await until('a moment of the relay’s window plays from the relay', async () => (await page.status()).startsWith("the relay's last") && (await page.plays()) && near(await page.at(), NOW - MINUTE, 25 * SECOND))

// Three days ago, by the field.
const local = (ms) => page.evaluate((ms) => new Date(ms - new Date(ms).getTimezoneOffset() * 60_000).toISOString().slice(0, 19), ms)
const want = old + 3 * MINUTE
await page.fill('.go-to input', await local(want))
await page.press('.go-to input', 'Enter')
await until('a time typed in plays, days ago', async () => (await page.status()) === 'playing the recording' && (await page.plays()) && near(await page.at(), want))
const day = await page.evaluate((ms) => new Date(ms).toLocaleDateString(undefined, { weekday: 'short', year: 'numeric', month: 'short', day: 'numeric' }), want)
check('the axis says which day it shows', (await page.locator('.axis .days').textContent()).includes(day), await page.locator('.axis .days').textContent())
check('and so does the playhead', (await page.locator('.deck .when').textContent()).length > '12:00:00 PM'.length, await page.locator('.deck .when').textContent())
await page.shot('days-ago')

// The same place after a reload, from another page, and of another camera.
await page.reload()
await until('a reload comes back to it', async () => (await page.status()) === 'playing the recording' && near(await page.at(), want, 30 * SECOND))
await page.click('.side a[href="#/cameras"]')
await page.waitForFunction(() => location.hash === '#/cameras')
await page.goBack()
await until('and so does the way back from another page', async () => near(await page.at(), want, 40 * SECOND) && (await page.plays()))
await page.selectOption('select[aria-label=camera]', { label: 'yard #1' })
await until('another camera opens at the same moment', async () => page.url().includes(hexOf(other.id)) && near(await page.at(), want, 60 * SECOND) && (await page.plays()))

// Over frames the camera's capture dropped.
await page.fill('.go-to input', await local(dropped + 7 * SECOND))
await page.press('.go-to input', 'Enter')
await until('a hole in a recording is played over', async () => near(await page.at(), dropped + 17.5 * SECOND, 2.5 * SECOND) && (await page.plays()) && (await page.status()) === 'playing the recording')
// Chromium stops short of a hole, by more on a busy machine, and says so once.
// Here what is buffered is said to end a little later, so that it always does.
await page.evaluate(() => {
	const real = Object.getOwnPropertyDescriptor(SourceBuffer.prototype, 'buffered')
	window.unshort = () => Object.defineProperty(SourceBuffer.prototype, 'buffered', real)
	Object.defineProperty(SourceBuffer.prototype, 'buffered', {
		configurable: true,
		get() {
			const v = real.get.call(this)

			return { length: v.length, start: (i) => v.start(i), end: (i) => v.end(i) + 0.15 }
		},
	})
})
await page.fill('.go-to input', await local(dropped + 7 * SECOND))
await page.press('.go-to input', 'Enter')
await until('and goes back before it', async () => near(await page.at(), dropped + 5 * SECOND, 5 * SECOND))
await until('and again when the player stops short of it', async () => near(await page.at(), dropped + 17.5 * SECOND, 2.5 * SECOND) && (await page.plays()))
await page.evaluate(() => window.unshort())
await page.fill('.go-to input', await local(want))
await page.press('.go-to input', 'Enter')
await until('and the days before are gone back to', async () => near(await page.at(), want, 30 * SECOND) && (await page.plays()))

// Along the time.
const shown = () => page.evaluate(() => { const q = new URLSearchParams(location.hash.split('?')[1]); return [q.get('to') === null ? null : Date.parse(q.get('to')), q.get('span')] })
const [was] = await shown()
await page.click('button:has-text("earlier")')
await until('earlier shows half an axis before', async () => near((await shown())[0], was - HOUR / 2, 2 * SECOND))
await page.click('button:has-text("later")')
await until('and later goes back', async () => near((await shown())[0], was, 2 * SECOND))
await page.click('button[aria-label="zoom in"]')
await until('zooming in shows less, about the playhead', async () => (await shown())[1] === '15m' && (await page.locator('.axis line.head').count()) === 1)
await page.click('.axis-controls button:has-text("now")')
await until('now follows the clock again', async () => (await shown())[0] === null && (await page.locator('.axis-controls button:has-text("later")').isDisabled()))

// A stored moment picked while the axis is still being read.
hold = 2500
await page.goto('about:blank')
await page.goto(`${app.base}/#/${deck}?span=1h`)
await page.waitForSelector('.axis svg')
check('the axis is not read yet', (await page.locator('.axis rect.lamina').count()) === 0)
await page.click_(15 * MINUTE, HOUR)
await until('a stored moment picked while the axis is read plays itself', async () => (await page.status()) === 'playing the recording' && near(await page.at(), NOW - 15 * MINUTE, 30 * SECOND) && (await page.plays()))
if (failures() > 0) console.log(await page.status(), iso(await page.at()), iso(NOW), await page.evaluate(() => [document.querySelector('video').paused, document.querySelector('video').currentTime]))
hold = 0
await page.context().close()

// The same address in another time zone, one that is not a whole hour from any.
page = await open({ zone: 'Asia/Kolkata', width: 390 })
await page.go(`${deck}?at=${iso(want)}&span=24h`)
await until('an address is the same moment in another time zone', async () => near(await page.at(), want, 30 * SECOND) && (await page.plays()))
const written = await page.inputValue('.go-to input')
check('and is written on that zone’s clock', near(Date.parse(`${written}+05:30`), want, 60 * SECOND), written)
const ticks = await page.locator('.axis .ticks span').evaluateAll((v) => v.map((e) => ({ text: e.firstChild.textContent, day: e.querySelector('small')?.textContent, left: e.getBoundingClientRect().left, right: e.getBoundingClientRect().right })))
check('whose round hours the axis marks', ticks.length >= 2 && ticks.every((t) => /^\d+:00/.test(t.text)), JSON.stringify(ticks))
check('with a date where the axis begins and at midnight', ticks[0].day !== undefined && ticks.filter((t) => t.text.startsWith('12:00 AM')).every((t) => t.day !== undefined), JSON.stringify(ticks))
check('and none over another on a phone', ticks.every((t, i) => i === 0 || t.left >= ticks[i - 1].right), JSON.stringify(ticks))
check('nor is the page wider than it', (await page.wide()) <= 0)
await page.shot('phone')

await app.close()
console.log(failures() === 0 ? '\nall passed' : `\n${failures()} failed`)
process.exit(failures() === 0 ? 0 : 1)
