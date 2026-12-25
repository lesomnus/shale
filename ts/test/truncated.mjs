// test/truncated.mjs: a lamina cut short, read for playing (src/truncated.ts),
// against recordings ffmpeg makes here with fragments of 200 ms, as a
// producer writes them (§38.1): wherever it is cut, it ends where reading all
// of it says it does, every moment of it begins at the right keyframe, and
// neither takes more than a few reads of a bounded size.
//
//   node test/truncated.mjs
//
// Needs ffmpeg on PATH.
import { execFileSync } from 'node:child_process'
import { mkdirSync, readFileSync } from 'node:fs'
import { createServer } from 'vite'
import { check, failures } from './page.mjs'

const OUT = process.env.OUT ?? 'test/shots-truncated'
mkdirSync(OUT, { recursive: true })
const vite = await createServer({ server: { middlewareMode: true }, appType: 'custom', logLevel: 'error' })
const { openCut, truncated } = await vite.ssrLoadModule('/src/truncated.ts')
const { boxes } = await vite.ssrLoadModule('/src/fmp4.ts')

/** record is a picture and a tone, `rate` bits a second, a keyframe a second. */
function record(name, seconds, rate, more = []) {
	const file = `${OUT}/${name}`
	execFileSync('ffmpeg', [
		'-loglevel', 'error', '-y',
		'-f', 'lavfi', '-i', 'testsrc2=size=320x180:rate=10',
		'-f', 'lavfi', '-i', 'sine=frequency=440:sample_rate=48000',
		'-t', `${seconds}`,
		'-c:v', 'libx264', '-threads', '2', '-preset', 'ultrafast', '-profile:v', 'baseline', '-pix_fmt', 'yuv420p', '-g', '10', '-bf', '0', '-b:v', rate, '-minrate', rate, '-maxrate', rate, '-bufsize', rate, '-nal-hrd', 'cbr',
		'-c:a', 'aac',
		'-movflags', '+frag_keyframe+empty_moov+default_base_moof', ...more,
		file,
	])

	return new Uint8Array(readFileSync(file))
}

/** reader answers ranges of a file, as a node does, and counts what was asked. */
function reader(b) {
	const r = async (from, to) => {
		if (!(from >= 0 && from < to && to <= b.length)) throw new Error(`no range: ${from}-${to} of ${b.length}`)
		r.reads++
		r.bytes += to - from
		r.most = Math.max(r.most, to - from)

		return b.slice(from, to)
	}

	return Object.assign(r, { reads: 0, bytes: 0, most: 0 })
}
const open = (b) => openCut(reader(b), b.length)
/** keyOf is the keyframe a moment begins at, by all of the bytes. */
const keyOf = (t, s) => t.keys.findLast((k) => (k.time - t.keys[0].time) / t.init.timescale <= s) ?? t.keys[0]
const same = (a, b) => a.offset === b.offset && a.time === b.time

const small = record('small.mp4', 12, '300k', ['-frag_duration', '200000'])
{
	const frags = boxes(small).filter((x) => x.type === 'moof').map((x) => x.off)
	const mdats = boxes(small).filter((x) => x.type === 'mdat').map((x) => x.end)
	check('small: fragments shorter than a keyframe interval', frags.length > 50, `${frags.length}`)
	const wrong = []
	for (const [i, off] of frags.entries()) {
		// At its start, inside its moof, at its mdat's header, inside its mdat, a byte short, whole, and a byte over.
		for (const n of [off, off + 40, mdats[i] - 700, mdats[i] - 1, mdats[i], mdats[i] + 1, mdats[i] + 7]) {
			const b = small.slice(0, n)
			const [got, want] = [await open(b), truncated(b)]
			const whole = mdats.filter((e) => e <= n).at(-1)
			if (got?.dataEnd !== want?.dataEnd || want?.dataEnd !== whole || Math.abs((got?.seconds ?? 0) - (want?.seconds ?? 0)) > 0.03) wrong.push([n, got?.dataEnd, want?.dataEnd, whole, got?.seconds, want?.seconds])
		}
	}
	check('small: ends with its last whole fragment, wherever it is cut', wrong.length === 0, JSON.stringify(wrong.slice(0, 3)))
	check('small: nothing in one cut before that', (await open(small.slice(0, frags[0]))) === undefined && (await open(small.slice(0, 100))) === undefined && (await open(small.slice(0, 1))) === undefined)
	check('small: nor in what is no recording', (await open(new Uint8Array(3_000_000))) === undefined && (await open(new Uint8Array(3_000_000).fill(0x6d))) === undefined)
	const zeros = new Uint8Array(mdats[20] + 5000)
	zeros.set(small.subarray(0, mdats[20]))
	check('small: zeros after its end are no part of it', (await open(zeros))?.dataEnd === mdats[20])
	const failing = await openCut(async () => { throw new Error('503 from the node') }, small.length).catch((err) => String(err))
	check('small: one that cannot be read is not one with nothing in it', String(failing).includes('503'), String(failing))
}

for (const [name, more] of [['large', ['-frag_duration', '200000']], ['coarse', []]]) {
	// 45 MB; `coarse` has one fragment a keyframe, each of half a megabyte.
	const b = record(`${name}.mp4`, 90, '4M', more)
	const cut = b.slice(0, Math.floor(b.length * 0.93) - 1234)
	const all = truncated(cut)
	const r = reader(cut)
	const got = await openCut(r, cut.length)
	check(`${name}: the true end`, got.dataEnd === all.dataEnd && Math.abs(got.seconds - all.seconds) < 0.03, `${got.dataEnd} ${all.dataEnd} ${got.seconds} ${all.seconds}`)
	check(`${name}: from its head and tail alone`, r.bytes < 5 << 20 && r.bytes < cut.length / 5, `${r.reads} reads, ${r.bytes} of ${cut.length} bytes`)
	const wrong = []
	let [most, reads, near] = [0, 0, 0]
	for (let s = 0; s < all.seconds + 1; s += 0.37) {
		r.reads = r.bytes = r.most = 0
		const k = await got.keyAt(s)
		if (!same(k, keyOf(all, s))) wrong.push([s, k, keyOf(all, s)])
		if (s < 1) near = Math.max(near, r.bytes)
		most = Math.max(most, r.most)
		reads = Math.max(reads, r.reads)
	}
	check(`${name}: every moment begins at its keyframe`, wrong.length === 0, JSON.stringify(wrong.slice(0, 3)))
	check(`${name}: in a few reads, none of them large`, most <= 4 << 20 && reads <= 6, `${reads} reads of at most ${most} bytes`)
	check(`${name}: and one near its start reads only that`, near <= 4 << 20, `${near}`)
}

// A camera that was still and then was not: its rate says little of where a moment is.
{
	const file = `${OUT}/uneven.mp4`
	execFileSync('ffmpeg', ['-loglevel', 'error', '-y', '-f', 'lavfi', '-i', 'color=gray:size=320x180:rate=10:d=60', '-f', 'lavfi', '-i', 'testsrc2=size=320x180:rate=10:d=60,noise=alls=60:allf=t', '-filter_complex', '[0][1]concat', '-c:v', 'libx264', '-threads', '2', '-preset', 'ultrafast', '-profile:v', 'baseline', '-pix_fmt', 'yuv420p', '-g', '10', '-crf', '8', '-movflags', '+frag_keyframe+empty_moov+default_base_moof', '-frag_duration', '200000', file])
	const b = new Uint8Array(readFileSync(file))
	const cut = b.slice(0, b.length - 999)
	const all = truncated(cut)
	const r = reader(cut)
	const got = await openCut(r, cut.length)
	const wrong = []
	let reads = 0
	for (let s = 0; s < all.seconds; s += 0.7) {
		r.reads = 0
		if (!same(await got.keyAt(s), keyOf(all, s))) wrong.push(s)
		reads = Math.max(reads, r.reads)
	}
	check('uneven: its second half is most of it', all.keys.find((k) => k.time / all.init.timescale > 59).offset < cut.length / 20 && cut.length > 20e6, `${cut.length}`)
	check('uneven: every moment begins at its keyframe', wrong.length === 0, JSON.stringify(wrong))
	check('uneven: in some reads', reads <= 12, `${reads}`)
}

await vite.close()
console.log(failures() === 0 ? '\nall passed' : `\n${failures()} failed`)
process.exit(failures() === 0 ? 0 : 1)
