// test/export.mjs: the export's joining of laminae (src/export.ts) against
// recordings ffmpeg makes here, read back by ffprobe and played by headless
// Chromium from the file, as a download would be (§40):
//
//   node test/export.mjs
//
// Needs ffmpeg and ffprobe on PATH and `npx playwright install chromium`.
// The joined files are left under OUT.
import { execFileSync } from 'node:child_process'
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join as path } from 'node:path'
import { chromium } from 'playwright'
import { createServer } from 'vite'

const OUT = process.env.OUT ?? 'test/shots-export'
mkdirSync(OUT, { recursive: true })

const vite = await createServer({ server: { middlewareMode: true }, appType: 'custom', logLevel: 'error' })
const { join, joins, split, admit, Apart, Changed } = await vite.ssrLoadModule('/src/export.ts')
const { truncated } = await vite.ssrLoadModule('/src/truncated.ts')
const { boxes } = await vite.ssrLoadModule('/src/fmp4.ts')

/** record is 15 s of a picture and a tone as the producer writes them (§38.1). */
function record(name, size = '320x180', rate = 10, more = []) {
	const file = path(OUT, name)
	execFileSync('ffmpeg', [
		'-loglevel', 'error', '-y',
		'-f', 'lavfi', '-i', `testsrc2=size=${size}:rate=${rate}`,
		'-f', 'lavfi', '-i', 'sine=frequency=440:sample_rate=48000',
		'-t', '15',
		'-c:v', 'libx264', '-profile:v', 'baseline', '-level', '4.0', '-pix_fmt', 'yuv420p', '-g', `${rate}`, '-bf', '0', ...more,
		'-video_track_timescale', '90000',
		'-c:a', 'aac',
		'-movflags', '+frag_keyframe+empty_moov+default_base_moof',
		file,
	])
	const b = new Uint8Array(readFileSync(file))
	const all = boxes(b)
	const at = all.findIndex((x) => x.type === 'moof')
	// Where each fragment begins: frag_keyframe makes every one a keyframe's.
	const frags = all.filter((x) => x.type === 'moof').map((x) => x.off)

	return { init: b.subarray(0, all[at].off), b, frags }
}

/** piece is a lamina of a recording, fragments `from` to `to`, its session's zero at `zero` ms. */
function piece(r, zero, from = 0, to = r.frags.length) {
	const end = to < r.frags.length ? r.frags[to] : r.b.length
	return { init: r.init, fragments: r.b.slice(r.frags[from], end), zero }
}

/** probe is the video and audio packets of a file, by ffprobe, and its duration. */
function probe(file) {
	const packets = (stream) =>
		execFileSync('ffprobe', ['-v', 'error', '-select_streams', stream, '-show_entries', 'packet=dts_time,duration_time', '-of', 'csv=p=0', file])
			.toString()
			.trim()
			.split('\n')
			.map((l) => l.split(',').map(Number))
			.map(([dts, duration]) => ({ dts, duration }))
	const duration = Number(execFileSync('ffprobe', ['-v', 'error', '-show_entries', 'format=duration', '-of', 'csv=p=0', file]).toString())
	const created = execFileSync('ffprobe', ['-v', 'error', '-show_entries', 'format_tags=creation_time', '-of', 'csv=p=0', file]).toString().trim()

	return { video: packets('v:0'), audio: packets('a:0'), duration, created }
}

let failed = 0
function check(what, ok, detail = '') {
	console.log(`${ok ? 'ok  ' : 'FAIL'} ${what}${detail === '' ? '' : `: ${detail}`}`)
	if (!ok) failed++
}
const near = (a, b, e = 0.15) => Math.abs(a - b) <= e

/** durations is what an init segment says in `mvhd` and each track's `tkhd` and `mdhd`. */
function durations(b) {
	const v = new DataView(b.buffer, b.byteOffset, b.byteLength)
	const children = (x) => boxes(b, x.off + x.hdr, x.end)
	const one = (xs, type) => xs.find((x) => x.type === type)
	const at = (x, v0, v1) => {
		const p = x.off + x.hdr
		return b[p] === 1 ? v.getBigUint64(p + v1) : BigInt(v.getUint32(p + v0))
	}
	const moov = children(one(boxes(b), 'moov'))
	const out = [at(one(moov, 'mvhd'), 16, 24)]
	for (const trak of moov.filter((x) => x.type === 'trak').map(children)) {
		out.push(at(one(trak, 'tkhd'), 20, 28), at(one(children(one(trak, 'mdia')), 'mdhd'), 16, 24))
	}

	return out
}

/** rising is whether decode times only go up. */
const rising = (ps) => ps.every((p, i) => i === 0 || p.dts > ps[i - 1].dts)

/** jump is the largest step between decode times and where it is. */
function jump(ps) {
	let at = 0
	let gap = 0
	for (let i = 1; i < ps.length; i++) {
		const d = ps[i].dts - ps[i - 1].dts
		if (d > gap) [gap, at] = [d, ps[i].dts]
	}
	return { gap, at }
}

const T0 = Date.parse('2026-10-05T01:00:00Z')
const a = record('a.mp4')
// ffmpeg's own first step (the encoder's first frame, AAC's priming) is the
// largest a recording has before any joining.
const own = { video: jump(probe(path(OUT, 'a.mp4')).video).gap, audio: jump(probe(path(OUT, 'a.mp4')).audio).gap }
const files = {}
function write(name, pieces) {
	const r = join(pieces)
	files[name] = path(OUT, name)
	writeFileSync(files[name], r.bytes)
	const said = durations(r.bytes)
	check(`${name}: no duration but the mehd's`, said.length === 5 && said.every((d) => d === 0n), said.join(' '))
	return { ...probe(files[name]), start: r.start }
}

// An encoder restarted with the same settings, 15 s on: decode times start
// again at zero in the second lamina.
{
	const p = write('restart.mp4', [piece(a, T0), piece(a, T0 + 15_000)])
	check('restart: video decode times rise', rising(p.video))
	check('restart: audio decode times rise', rising(p.audio))
	check('restart: 30 s long', near(p.duration, 30), `${p.duration}`)
	const j = jump(p.video)
	check('restart: no gap', j.gap <= own.video + 1e-6, `largest step ${j.gap.toFixed(3)} s at ${j.at}`)
	check('restart: creation time is the first sample', p.created === '2026-10-05T01:00:00.000000Z', p.created)
}

// The same, and 10 s with nothing recorded between them.
{
	const p = write('gap.mp4', [piece(a, T0), piece(a, T0 + 25_000)])
	check('gap: video decode times rise', rising(p.video))
	check('gap: audio decode times rise', rising(p.audio))
	const j = jump(p.video)
	check('gap: the second lamina begins at 25 s', near(j.at, 25) && near(j.gap, 10.1), `step ${j.gap.toFixed(3)} s at ${j.at}`)
	check('gap: 40 s long', near(p.duration, 40), `${p.duration}`)
	const ja = jump(p.audio)
	check('gap: audio begins again at 25 s', near(ja.at, 25), `at ${ja.at}`)
}

// One session cut into two laminae, the second's date_started 300 ms late:
// the session's own decode times go on, the wall clock's error does not.
{
	const half = Math.floor(a.frags.length / 2)
	const split = Number(execFileSync('ffprobe', ['-v', 'error', '-select_streams', 'v:0', '-show_entries', 'packet=dts_time', '-of', 'csv=p=0', path(OUT, 'a.mp4')]).toString().trim().split('\n')[half * 10])
	const p = write('session.mp4', [piece(a, T0, 0, half), piece(a, T0 + 300, half)])
	check('session: split at a keyframe', near(split, half), `${split}`)
	check('session: decode times rise', rising(p.video) && rising(p.audio))
	check('session: no gap', jump(p.video).gap <= own.video + 1e-6 && jump(p.audio).gap <= own.audio + 1e-6, `${jump(p.video).gap} ${jump(p.audio).gap}`)
	check('session: as recorded', p.video.length === probe(path(OUT, 'a.mp4')).video.length && p.video.every((x, i) => near(x.dts, probe(path(OUT, 'a.mp4')).video[i].dts, 1e-6)))
	check('session: 15 s long', near(p.duration, 15), `${p.duration}`)
}

// A range that begins at a keyframe in the middle of a lamina begins at zero.
{
	const p = write('middle.mp4', [piece(a, T0, 5), piece(a, T0 + 15_000)])
	check('middle: begins at zero', near(p.video[0].dts, 0, 0.01), `${p.video[0].dts}`)
	check('middle: the second lamina at 10 s', near(jump(p.video).at, 10), `${jump(p.video).at}`)
	check('middle: creation time is the first sample', p.created === '2026-10-05T01:00:05.000000Z', p.created)
	// The first sample is the keyframe at 5 s, or the audio beside it.
	check('middle: start is the first sample', near(p.start, T0 + 5000, 50), `${p.start - T0}`)
}

// A lamina cut short, wherever: its whole fragments and none of the torn one,
// and when it ended. It says of its fragments what an index would.
{
	const says = (n) => truncated(a.b.slice(0, n))
	const ends = [...a.frags.slice(1), boxes(a.b).findLast((x) => x.type === 'mdat').end]
	check('cut: ends with its last whole fragment', ends.every((end, i) => says(end)?.dataEnd === end && [1, 7, 100].every((k) => says(end + k)?.dataEnd === end && says(end - k)?.dataEnd === (i === 0 ? undefined : ends[i - 1]))))
	check('cut: none before the first whole fragment', says(a.frags[0]) === undefined && says(100) === undefined && truncated(new Uint8Array(1000)) === undefined)
	const all = says(ends[9])
	check('cut: every keyframe', all.keys.length === 10 && all.keys.every((k, i) => k.offset === a.frags[i] && near(k.time / 90_000, i, 0.05)), JSON.stringify(all.keys))
	check('cut: as long as it is', near(all.seconds, 10, 0.05), `${all.seconds}`)
	// Fragments of 200 ms, as the producer writes: most begin with no keyframe.
	const file = path(OUT, 'short.mp4')
	execFileSync('ffmpeg', ['-loglevel', 'error', '-y', '-i', path(OUT, 'a.mp4'), '-c', 'copy', '-movflags', '+frag_keyframe+empty_moov+default_base_moof', '-frag_duration', '200000', file])
	const short = truncated(new Uint8Array(readFileSync(file)))
	check('cut: only keyframes', short.keys.length === 15 && short.keys.every((k, i) => near(k.time / short.init.timescale, i, 0.05)), JSON.stringify(short.keys))

	const cut = all.dataEnd
	const middle = { init: all.init.bytes, fragments: a.b.slice(all.keys[0].offset, cut), zero: T0 + 20_000 }
	const p = write('restarted.mp4', [piece(a, T0), middle, piece(a, T0 + 40_000)])
	check('cut: one file, each part where it was recorded', rising(p.video) && p.video.length === 400 && near(p.video[150].dts, 20) && near(p.video[250].dts, 40), `${p.video.length}`)
	execFileSync('ffmpeg', ['-nostdin', '-v', 'error', '-xerror', '-i', files['restarted.mp4'], '-f', 'null', '-'])
}

// Another picture size cannot share the init segment.
{
	const b = record('b.mp4', '640x360')
	let caught
	try {
		join([piece(a, T0), piece(b, T0 + 15_000)])
	} catch (err) {
		caught = err
	}
	check('changed: refused at the second lamina', caught instanceof Changed && caught.piece === 1, String(caught))
	check('changed: known from the init segments', !joins(a.init, b.init) && joins(a.init, record('c.mp4').init))
}

// Another frame rate, and a bitrate (`btrt`), is decoded the same: one file.
{
	const b = record('rate.mp4', '320x180', 15, ['-maxrate', '3M', '-bufsize', '6M'])
	const entries = (init) => Buffer.from(init.subarray(Buffer.from(init).indexOf('stsd')))
	check('rate: the init segments differ', !entries(a.init).equals(entries(b.init)))
	const p = write('rate.joined.mp4', [piece(a, T0), piece(b, T0 + 15_000)])
	check('rate: every packet', p.video.length === 15 * 10 + 15 * 15, `${p.video.length}`)
	check('rate: decode times rise', rising(p.video) && rising(p.audio))
	check('rate: a frame each 1/10 s, then 1/15 s', near(p.video[50].dts - p.video[49].dts, 1 / 10, 0.001) && near(p.video[250].dts - p.video[249].dts, 1 / 15, 0.001))
	check('rate: 30 s long', near(p.duration, 30), `${p.duration}`)
	const pictures = (file) =>
		execFileSync('ffmpeg', ['-v', 'error', '-i', file, '-map', '0:v', '-fps_mode', 'passthrough', '-f', 'framemd5', '-'])
			.toString()
			.split('\n')
			.filter((l) => l !== '' && !l.startsWith('#'))
			.map((l) => l.split(',').at(-1).trim())
	const got = pictures(files['rate.joined.mp4']).slice(150)
	check('rate: the pictures after the change are as recorded', got.length === 225 && got.join() === pictures(path(OUT, 'rate.mp4')).join())
}

// The two SPSs of internal/mp4export/config_test.go: one camera at 25 and at 30 fps.
{
	const { sampleEntries } = await vite.ssrLoadModule('/src/config.ts')
	const box = (type, ...parts) => {
		const body = Buffer.concat([Buffer.from(type), ...parts])
		const size = Buffer.alloc(4)
		size.writeUInt32BE(body.length + 4)
		return Buffer.concat([size, body])
	}
	const stsd = (sps, pps) => {
		const [s, p] = [Buffer.from(sps, 'hex'), Buffer.from(pps, 'hex')]
		return box('stsd', Buffer.from([0, 0, 0, 0, 0, 0, 0, 1]), box('avc1', Buffer.alloc(78), box('avcC', Buffer.from([1, s[1], s[2], s[3], 0xff, 0xe1, 0, s.length]), s, Buffer.from([1, 0, p.length]), p)))
	}
	const compare = (x, y) => Buffer.from(sampleEntries(x)).equals(Buffer.from(sampleEntries(y)))
	const at25 = stsd('67640028acd381e0089f96100000030010000003032840', '68ee3cb0')
	check('sps: 25 and 30 fps are decoded the same', compare(at25, stsd('67640028acd381e0089f961000003e90000ea9c840', '68ee3cb0')))
	check('sps: another PPS is not', !compare(at25, stsd('67640028acd381e0089f96100000030010000003032840', '68ee3c80')))
	check('sps: another level is not', !compare(at25, stsd('6764002aacd381e0089f96100000030010000003032840', '68ee3cb0')))
	check('sps: what does not read is compared as it is', !compare(at25, stsd('67640028acd381', '68ee3cb0')))
}

// What a range across a change is offered as, as internal/mp4export's Prepare says it.
{
	const other = { init: record('d.mp4', '640x360').init }
	const l = (r, start, end) => ({ init: r.init, start, end })
	const said = (ls, a, b) => split(ls, a, b).map((p) => `${p.from}-${p.to}`).join(' ')
	check('split: no change', said([l(a, 10, 20), l(a, 20, 30)], 12, 28) === '12-28')
	check('split: one change', said([l(a, 10, 20), l(other, 20, 30)], 12, 28) === '12-20 20-28')
	check('split: and back', said([l(a, 10, 20), l(other, 20, 30), l(a, 30, 40)], 0, 50) === '0-20 20-30 30-50')
	check('split: overlapping', said([l(a, 10, 22), l(other, 20, 30)], 12, 28) === '12-20 22-28')
}

// Asking the Control Plane first: what it answers, and that a failure to ask is no refusal.
{
	const { createServer: serve } = await import('node:http')
	const answers = {
		'/ok': [204, {}, ''],
		'/file': [200, { 'Content-Type': 'video/mp4' }, 'an older server sends the file'],
		'/apart': [422, { 'Content-Type': 'application/json' }, JSON.stringify({ error: 'encoder_changed', parts: [{ from: '2026-10-05T01:00:00Z', to: '2026-10-05T01:00:20.5Z' }, { from: '2026-10-05T01:00:20.5Z', to: '2026-10-05T01:01:00Z' }] })],
		'/busy': [429, { 'Content-Type': 'text/plain' }, 'too many concurrent exports\n'],
	}
	const asked = []
	const s = serve((req, res) => {
		asked.push(req.url)
		const [code, headers, body] = answers[req.url.split('?')[0]]
		res.writeHead(code, headers).end(body)
	})
	await new Promise((ok) => s.listen(0, '127.0.0.1', ok))
	const base = `http://127.0.0.1:${s.address().port}`
	const ask = (p) => admit(`${base}${p}?token=t`).then(() => 'admitted', (e) => e)
	check('admit: 204', (await ask('/ok')) === 'admitted' && asked[0] === '/ok?token=t&check=1', asked[0])
	check('admit: a server that does not know check', (await ask('/file')) === 'admitted')
	const apart = await ask('/apart')
	check('admit: the parts', apart instanceof Apart && apart.parts.length === 2 && apart.parts[0].to === T0 + 20_500 && apart.parts[1].from === T0 + 20_500, JSON.stringify(apart.parts))
	const busy = await ask('/busy')
	check('admit: any other refusal says why', busy instanceof Error && busy.message === 'too many concurrent exports', String(busy))
	s.closeAllConnections()
	await new Promise((ok) => s.close(ok))
	check('admit: no answer decides nothing', (await ask('/ok')) === 'admitted')
}

// Chromium plays the files as they are, through the gap.
{
	const browser = await chromium.launch()
	const page = await browser.newPage()
	await page.route('http://export.test/**', (route) => {
		const name = new URL(route.request().url()).pathname.slice(1)
		if (name === '') return route.fulfill({ contentType: 'text/html', body: '<video id=v muted></video>' })
		// In ranges, as a file on disk is read: Chromium does not read `mehd`,
		// and guesses short from a stream it cannot seek.
		const b = readFileSync(files[name])
		const [, from, to] = route.request().headers().range?.match(/^bytes=(\d+)-(\d*)$/) ?? [null, '0', '']
		const end = to === '' ? b.length - 1 : Math.min(Number(to), b.length - 1)
		return route.fulfill({
			status: 206,
			contentType: 'video/mp4',
			headers: { 'Accept-Ranges': 'bytes', 'Content-Range': `bytes ${from}-${end}/${b.length}` },
			body: b.subarray(Number(from), end + 1),
		})
	})
	await page.goto('http://export.test/')
	for (const [name, until] of [['restart.mp4', 29], ['gap.mp4', 39], ['rate.joined.mp4', 29]]) {
		const r = await page.evaluate(
			async ([name, until]) => {
				const v = document.getElementById('v')
				v.src = '/' + name
				await new Promise((ok, fail) => {
					v.onloadedmetadata = ok
					v.onerror = () => fail(new Error(String(v.error?.message)))
				})
				const duration = v.duration
				// Past the restart and the gap, quickly.
				v.playbackRate = 16
				await v.play()
				const t0 = performance.now()
				while (v.currentTime < until && !v.ended && performance.now() - t0 < 20_000) await new Promise((r) => setTimeout(r, 100))
				return { duration, reached: v.currentTime, error: v.error?.message ?? null }
			},
			[name, until],
		)
		check(`chromium: ${name} plays through`, r.error === null && r.reached >= until, JSON.stringify(r))
		check(`chromium: ${name} is as long as it is`, near(r.duration, until + 1, 0.2), `${r.duration}`)
	}
	await browser.close()
}

await vite.close()
console.log(failed === 0 ? 'all passed' : `${failed} failed`)
process.exit(failed === 0 ? 0 : 1)
