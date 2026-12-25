// test/cut.mjs: recordings cut short with their producer on the Playback
// page (§15, §40.5), in headless Chromium, over recordings ffmpeg makes and
// APIs this test answers: a whole one, one that ends inside a fragment, and
// a whole one after it play one after another, each to its last picture.
// What the timeline says of the second one's end is an estimate, here too
// late and too early. Then moments in it and after its end, one with nothing
// in it, one with nothing after it, and what is still being stored.
//
//   node test/cut.mjs
//
// Needs ffmpeg on PATH and `npx playwright install chromium`.
import { execFileSync } from 'node:child_process'
import { mkdirSync, readFileSync } from 'node:fs'
import { HOUR, MINUTE, SECOND, check, failures, hexOf, id, iso, start, until } from './page.mjs'

const OUT = process.env.OUT ?? 'test/shots-cut'
mkdirSync(OUT, { recursive: true })
const file = `${OUT}/lamina.mp4`
// A keyframe a second and fragments of 200 ms, as a producer writes them.
execFileSync('ffmpeg', ['-loglevel', 'error', '-y', '-f', 'lavfi', '-i', 'testsrc2=size=320x180:rate=10', '-t', '20', '-c:v', 'libx264', '-threads', '2', '-preset', 'ultrafast', '-profile:v', 'baseline', '-pix_fmt', 'yuv420p', '-g', '10', '-movflags', '+frag_keyframe+empty_moov+default_base_moof', '-frag_duration', '200000', file])
const whole = readFileSync(file)
const fragments = []
for (let at = 0; at + 8 <= whole.length; at += whole.readUInt32BE(at)) if (whole.toString('latin1', at + 4, at + 8) === 'moof') fragments.push(at)
const times = execFileSync('ffprobe', ['-v', 'error', '-show_entries', 'packet=pos,dts_time', '-of', 'csv=p=0', file]).toString().trim().split('\n').map((l) => l.split(',').map(Number))
/** The torn one: 12 s and some of the picture, its last fragment a hundred bytes short of its next. */
const torn = fragments.findIndex((off) => times.find(([, pos]) => pos > off)[0] >= 12.3)
const cut = whole.subarray(0, fragments[torn + 1] - 100)
/** What it has, in ms: up to where the torn fragment begins. */
const HAS = Math.round(times.find(([, pos]) => pos > fragments[torn])[0] * SECOND)

const NOW = Math.floor(Date.now() / 1000) * 1000
const T = NOW - 5 * HOUR
const bytes = { whole, cut, empty: whole.subarray(0, fragments[1] - 100) }
let n = 100
const lamina = (of, at, end, more = {}) => ({ laminaId: id(n++), dateStarted: iso(at), dateEnded: iso(end), size: `${bytes[of].length}`, url: `http://node.test/${of}`, state: 'READ_STATE_AVAILABLE', incomplete: of !== 'whole', endedEstimated: of !== 'whole', ...more })
/** Each scene is an hour of its own, a camera whose producer died at its 32nd second and was back at its 50th. */
const scene = (at, estimate, middle = 'cut') => [lamina('whole', at, at + 20 * SECOND), lamina(middle, at + 20 * SECOND, at + estimate), lamina('whole', at + 50 * SECOND, at + 70 * SECOND)]
const late = T
const early = T + 10 * MINUTE
const empty = T + 20 * MINUTE
const alone = T + 60 * MINUTE
const storing = NOW - 40 * MINUTE
const stored = [
	...scene(late, 80 * SECOND),
	...scene(early, 24 * SECOND),
	...scene(empty, 40 * SECOND, 'empty'),
	lamina('cut', alone, alone + 60 * SECOND),
	lamina('whole', storing, storing + 20 * SECOND),
	lamina('whole', storing + 3 * MINUTE, storing + 3 * MINUTE + 20 * SECOND),
].sort((a, b) => Date.parse(a.dateStarted) - Date.parse(b.dateStarted))
const gaps = [
	{ dateFrom: iso(storing + 20 * SECOND), dateTo: iso(storing + 80 * SECOND), reason: 'GAP_REASON_IN_PROGRESS' },
	{ dateFrom: iso(storing + 5 * MINUTE), dateTo: iso(storing + 6 * MINUTE), reason: 'GAP_REASON_IN_PROGRESS' },
]
const SET = id(8)
const camera = { id: id(9), alias: 'door', ordinal: 0, set: { id: SET }, profile: { durationSeconds: '60', keyframeIntervalMs: '1000' } }

const app = await start(OUT)
const cors = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Range' }
const page = await app.open({
	'/shale.SetService/Get': () => ({ id: SET, alias: 'gate' }),
	'/shale.SetService/List': () => ({ items: [{ id: SET, alias: 'gate' }] }),
	'/shale.SetService/Live': () => ({ sources: [] }),
	'/shale.SourceService/List': () => ({ items: [camera] }),
	'/shale.LaminaService/Timeline': (b) => {
		const [from, to] = [Date.parse(b.dateFrom), Date.parse(b.dateTo)]

		// As the Control Plane does, every one cut short that began before the end.
		return { sources: [{ sourceId: b.source.id, laminae: stored.filter((l) => Date.parse(l.dateStarted) < to && (l.incomplete || Date.parse(l.dateEnded) > from)), gaps: gaps.filter((g) => Date.parse(g.dateFrom) < to && Date.parse(g.dateTo) > from) }] }
	},
})
await page.route('http://node.test/**', (route) => {
	if (route.request().method() !== 'GET') return route.fulfill({ status: 204, headers: cors })
	const [, from, to] = route.request().headers().range.match(/^bytes=(\d+)-(\d+)$/)

	return route.fulfill({ status: 206, headers: cors, body: bytes[new URL(route.request().url()).pathname.slice(1)].subarray(Number(from), Number(to) + 1) })
})
const status = () => page.locator('.deck .under .badge').textContent()
const plays = () => page.evaluate(async () => {
	const v = document.querySelector('.deck video')
	const t = v.currentTime
	await new Promise((r) => setTimeout(r, 400))

	return !v.paused && v.videoWidth === 320 && v.currentTime > t
})
const at = () => page.evaluate(() => Date.parse(new URLSearchParams(location.hash.split('?')[1]).get('at')))
const near = (a, b, within = 6 * SECOND) => a >= b - within && a <= b + within
/** clock is a moment as the page writes it, with the date when it is not today's. */
const clock = (ms) => page.evaluate((ms) => import('/src/ui.tsx').then((m) => m.clock(ms)), ms)
const local = (ms) => page.evaluate((ms) => new Date(ms - new Date(ms).getTimezoneOffset() * 60_000).toISOString().slice(0, 19), ms)
const pick = async (ms) => {
	await page.fill('.go-to input', await local(ms))
	await page.press('.go-to input', 'Enter')
}
const deck = `playback/${hexOf(SET)}/${hexOf(camera.id)}`

/** through plays a scene from its 14th second and holds every picture shown to where it was recorded. */
async function through(what, from, middle) {
	await pick(from + 14 * SECOND)
	await until(`${what}: plays from before it`, async () => (await status()) === 'playing the recording' && (await plays()))
	await page.evaluate(() => {
		const v = document.querySelector('.deck video')
		window.shown = []
		const one = (_, m) => {
			window.shown.push(m.mediaTime)
			v.requestVideoFrameCallback(one)
		}
		v.requestVideoFrameCallback(one)
	})
	const says = middle === 0 ? /nothing recorded until .*; from there$/ : /^cut short at .*; nothing recorded until .*; from there$/
	await until(`${what}: and goes on after the gap, saying so`, async () => says.test(await status()) && (await plays()), 40_000)
	if (middle !== 0) check(`${what}: it says when it was cut`, (await status()).includes(await clock(from + 20 * SECOND + middle)), await status())
	await page.waitForTimeout(700)
	const shown = await page.evaluate(() => window.shown)
	const jumps = shown.flatMap((t, i) => (i > 0 && t - shown[i - 1] > 1 ? [{ from: shown[i - 1], to: shown[i] }] : []))
	check(`${what}: one gap, and no picture back`, jumps.length === 1 && shown.every((t, i) => i === 0 || t > shown[i - 1] - 0.001), JSON.stringify(jumps))
	// The gap's far side is the next one's start, the 50th second: all else is told from there.
	const zero = jumps[0]?.to - 50
	const last = jumps[0]?.from - zero
	const end = 20 + middle / 1000
	// Chromium stands up to 0.3 s short of the end of what it has.
	check(`${what}: played to its last whole fragment, and no further`, last <= end && last >= end - 0.45, `${last} of ${end}`)

	return shown.map((t) => t - zero)
}

await page.go(`${deck}?span=1h&to=${iso(late + 30 * MINUTE)}`)
await page.waitForSelector('.axis rect.lamina')
check('the axis draws the ones cut short apart', (await page.locator('.axis rect.lamina.cut').count()) >= 2, `${await page.locator('.axis rect.lamina.cut').count()}`)
check('and says what they are', (await page.locator('.axis .legend').textContent()).includes('cut short'))
await page.go(`${deck}?span=5m&to=${iso(late + 3 * MINUTE)}`)
await until('one says so on hover, and that its end is an estimate', async () => /about .* · cut short: the producer stopped before the end of this segment, and when is an estimate/.test(await page.locator('.axis rect.lamina.cut title').first().textContent()))
// Its estimate runs over the next, which it is not drawn over.
const boxes = async () => Promise.all([page.locator('.axis rect.lamina.cut').first().boundingBox(), page.locator('.axis rect.lamina:not(.cut)').nth(1).boundingBox()])
{
	const [a, b] = await boxes()
	check('and is not drawn over the next', a.x + a.width <= b.x + 1, JSON.stringify([a, b]))
}
await page.shot('estimated')

// Closer about a playhead that moves, which falls between milliseconds.
await pick(late + 5 * SECOND)
await until('the one before it plays', plays)
await page.locator('select[aria-label=span]').selectOption({ label: '15 min' })
await page.click('button[aria-label="zoom in"]')
await until('the axis is there about a playhead that moves', async () => page.url().includes('span=5m') && (await page.locator('.axis rect.lamina').count()) >= 3)

const shown = await through('an estimate too late', late, HAS)
check('with every second of it', Array.from({ length: Math.floor(HAS / 1000) }, (_, i) => 20.2 + i).every((s) => shown.some((t) => Math.abs(t - s) < 0.5)), JSON.stringify(shown.map((t) => +t.toFixed(1))))
await until('the axis then has its true end', async () => {
	const said = await page.locator('.axis rect.lamina.cut title').first().textContent()

	return said.includes(await clock(late + 20 * SECOND + HAS)) && !said.includes('about')
})
{
	const [a, b] = await boxes()
	const second = (await page.locator('.axis svg').boundingBox()).width / 300
	check('with the gap after it', near(b.x - a.x - a.width, (30 - HAS / 1000) * second, 2 * second), JSON.stringify([a, b]))
}
await page.shot('played')
await through('an estimate too early', early, HAS)
await through('one with nothing in it', empty, 0)

// Moments in it.
await pick(late + 27 * SECOND)
await until('a moment in it plays from there', async () => (await status()) === `playing a recording cut short at ${await clock(late + 20 * SECOND + HAS)}` && near(await at(), late + 27 * SECOND, 5 * SECOND) && (await plays()))
await pick(early + 30 * SECOND)
await until('and one after the estimate of its end', async () => (await status()).startsWith('playing a recording cut short at') && near(await at(), early + 30 * SECOND, 5 * SECOND))
await pick(late + 40 * SECOND)
await until('a moment after it was cut goes to the next, and says why', async () => (await status()) === `cut short at ${await clock(late + 20 * SECOND + HAS)}; from the next recording` && near(await at(), late + 50 * SECOND) && (await plays()))
await page.shot('after')
await page.reload()
await page.waitForSelector('.axis rect.lamina')
await pick(early + 40 * SECOND)
await until('and so before anything of it was read', async () => /^cut short at .*; from the next recording$/.test(await status()) && near(await at(), early + 50 * SECOND) && (await plays()))

// One with nothing for days after it but what is still being stored.
await pick(alone + 8 * SECOND)
await until('one with a long gap after it plays to its end and goes on', async () => /^cut short at .*; .* until .*; from there$/.test(await status()) && near(await at(), storing), 30_000)

// What is still being stored: its node has not finished with it.
await pick(storing + 40 * SECOND)
await until('a moment still being stored says so, and is no error', async () => /is still being stored, not yet available; from the next recording$/.test(await status()) && (await plays()) && near(await at(), storing + 3 * MINUTE))
check('the axis says it on hover too', (await page.locator('.axis rect.gap-in-progress title').first().textContent()).endsWith('still being stored, not yet available'))
await pick(storing + 5 * MINUTE + 10 * SECOND)
await until('and with nothing after it', async () => /is still being stored, not yet available$/.test(await status()))
await page.shot('storing')
await pick(storing + 3 * MINUTE + 12 * SECOND)
await until('and a recording before one ends with that', async () => (await status()) === 'what follows is still being stored, not yet available', 25_000)

// The last there is, cut short, and nothing being stored.
stored.splice(0, stored.length, lamina('cut', storing, storing + 60 * SECOND))
gaps.length = 0
await page.reload()
await page.waitForSelector('.axis rect.lamina')
await pick(storing + 5 * SECOND)
await until('the last one there is ends where it was cut', async () => (await status()) === `the recording was cut short at ${await clock(storing + HAS)}`, 25_000)
await pick(storing + 30 * SECOND)
await until('and a moment after that has nothing', async () => (await status()) === `cut short at ${await clock(storing + HAS)}; nothing recorded after it`)

await app.close()
console.log(failures() === 0 ? '\nall passed' : `\n${failures()} failed`)
process.exit(failures() === 0 ? 0 : 1)
