/**
 * Export: a range of a camera's recordings as one MP4 (§40). The laminae of
 * a range are fragmented MP4 whose decode times are their encoder session's
 * own: a session that began again begins again at zero. Played, each lamina
 * is placed on the wall clock by `timestampOffset`; exported, the placement
 * has to be in the file, so every fragment's `tfdt` is moved to where its
 * lamina sits on the wall clock and the result has one init segment.
 *
 * A lamina that goes on from the one before it in the same session keeps
 * the session's own decode times, which are exact, rather than its
 * `date_started`, which is not. Anything else is placed by the wall clock,
 * and never before what came before it. A gap stays a gap: the next
 * fragment's `tfdt` is where the recording begins again, which costs no
 * bytes, and a player that reads `tfdt` shows it as one.
 *
 * Laminae whose samples are decoded otherwise (the encoder changed: another
 * profile, size or codec) cannot share one init segment, and players do not
 * read a second sample entry per fragment, so the range is refused with the
 * parts that each export (`split`). Another frame rate or bitrate alone is
 * decoded the same, and shares it (config.ts).
 *
 * An incomplete lamina, one whose producer died before its end, has no index
 * and may end inside a fragment. It is exported up to its last whole one
 * (`truncated`), which is also what says when it ended.
 *
 * @module
 */

import { sampleEntries } from './config.js'
import { boxes, concat, find, parseInit, type Box, type Bytes, type Init, type Key } from './fmp4.js'

/** Piece is one lamina's part of an export. */
export interface Piece {
	/** The lamina's init segment. */
	init: Uint8Array
	/**
	 * Its fragments, whole `moof`s and `mdat`s from a keyframe on. Their
	 * `tfdt`s and `mfhd`s are rewritten in place.
	 */
	fragments: Uint8Array
	/** The wall clock, in ms, at decode time zero of the lamina's session. */
	zero: number
}

/** Changed is a piece whose track configuration is not the first piece's. */
export class Changed extends Error {
	constructor(readonly piece: number) {
		super('the encoder changed within the range')
	}
}

/** Part is a range of the wall clock, in ms: `from` until just before `to`. */
export interface Part {
	from: number
	to: number
}

/** Apart is a range across a change of the encoder, and its parts that each export as one file. */
export class Apart extends Error {
	constructor(readonly parts: Part[]) {
		super('the encoder changed within the range')
	}
}

/**
 * split is the parts of [a, b) that each export as one file, from its
 * laminae in order: one part unless the encoder changed. A part begins once
 * all that came before the change has ended, so that it holds none of it.
 */
export function split(laminae: { init: Uint8Array; start: number; end: number }[], a: number, b: number): Part[] {
	const out: Part[] = []
	let from = a
	let over = -Infinity
	for (const [i, l] of laminae.entries()) {
		if (i > 0 && !joins(laminae[i - 1]!.init, l.init)) {
			if (from < l.start) out.push({ from, to: l.start })
			from = Math.max(l.start, over)
		}
		over = Math.max(over, l.end)
	}
	if (from < b) out.push({ from, to: b })

	return out
}

/**
 * admit asks the Control Plane whether an export's URL will download, before
 * the browser is sent to it: a refusal there would replace the page. It
 * throws Apart for a range to export in parts, and what the answer says for
 * any other refusal. An answer the page cannot get decides nothing.
 */
export async function admit(url: string): Promise<void> {
	const check = new URL(url, globalThis.location?.href)
	check.searchParams.set('check', '1')
	let res: Response
	try {
		res = await fetch(check, { referrerPolicy: 'no-referrer', cache: 'no-store' })
	} catch {
		return
	}
	if (res.ok) {
		// A server that does not know `check` answers with the file itself.
		await res.body?.cancel()
		return
	}
	const text = await res.text()
	if (res.headers.get('Content-Type')?.startsWith('application/json')) {
		const said = JSON.parse(text) as { error?: string; message?: string; parts?: { from: string; to: string }[] }
		if (said.error === 'encoder_changed' && said.parts !== undefined) {
			throw new Apart(said.parts.map((p) => ({ from: Date.parse(p.from), to: Date.parse(p.to) })))
		}
	}
	throw new Error(text.trim() || `the export was refused (${res.status})`)
}

/**
 * How far a piece's wall clock placement may be from its predecessor's
 * session, in seconds, for the piece still to be taken as that session going
 * on: `date_started` is when the first fragment arrived, not when it began.
 */
const slack = 2

/** 1904-01-01, where an MP4's clock begins, in Unix seconds. */
const epoch1904 = 2082844800

/**
 * join is the pieces of a range as one MP4: the first piece's init segment,
 * then every piece's fragments placed on one timeline that begins at the
 * first piece's first sample. `start` is that sample's wall clock time, in
 * ms, which is also the file's `mvhd` creation time.
 */
export function join(pieces: Piece[]): { bytes: Bytes; start: number } {
	const head = pieces[0]
	if (head === undefined) throw new Error('nothing to export')
	const want = tracks(head.init)
	if (want === undefined) throw new Error('no init segment')

	// Per track: what is added to a decode time, and where the output so far ends.
	let shift = new Map<number, number>()
	const end = new Map<number, number>()
	// The current session's placement, in seconds: output time = session time + place.
	let place: number | undefined
	let origin = head.zero
	let seq = 0
	const out: Uint8Array[] = []
	for (const [i, p] of pieces.entries()) {
		const have = tracks(p.init)
		if (have === undefined || !compatible(want, have)) throw new Changed(i)
		const frags = scan(p.fragments, have)
		if (frags.length === 0) continue
		const first = new Map<number, number>()
		for (const f of frags) for (const t of f.trafs) if (!first.has(t.track)) first.set(t.track, t.time)
		const seconds = (track: number, ticks: number): number => ticks / have.get(track)!.timescale

		if (place === undefined) {
			// The output begins at the earliest first sample of any track.
			const lead = Math.min(...[...first].map(([track, t]) => seconds(track, t)))
			origin = p.zero + lead * 1000
			place = -lead
			shift = shifts(have, first, end, place)
		} else {
			const wall = (p.zero - origin) / 1000
			const goesOn = Math.abs(wall - place) <= slack && [...first].every(([track, t]) => !shift.has(track) || t + shift.get(track)! >= (end.get(track) ?? 0))
			if (!goesOn) {
				place = wall
				shift = shifts(have, first, end, place)
			} else {
				// A track the session had not sent yet joins at the session's placement.
				for (const [track, s] of shifts(have, first, end, place)) if (!shift.has(track)) shift.set(track, s)
			}
		}

		for (const f of frags) {
			setUint32(p.fragments, f.mfhd, ++seq)
			for (const t of f.trafs) {
				const s = shift.get(t.track)
				if (s === undefined) throw new Changed(i)
				const time = t.time + s
				writeTime(p.fragments, t.tfdt, time)
				end.set(t.track, Math.max(end.get(t.track) ?? 0, time + t.duration))
			}
		}
		out.push(p.fragments)
	}
	if (out.length === 0) throw new Error('nothing to export')

	return { bytes: concat([header(head.init, origin, end), ...out]), start: origin }
}

/**
 * shifts places a session's first samples at `place` seconds of the output,
 * each track no earlier than where it ends so far.
 */
function shifts(have: Map<number, Track>, first: Map<number, number>, end: Map<number, number>, place: number): Map<number, number> {
	const out = new Map<number, number>()
	for (const [track, t] of first) {
		const scale = have.get(track)!.timescale
		out.set(track, Math.max(Math.round(place * scale), (end.get(track) ?? 0) - t))
	}

	return out
}

/** Track is what an init segment says of one track. */
interface Track {
	timescale: number
	/** `trex`'s default sample duration. */
	duration: number
	/** What has to be the same for fragments to share the init segment. */
	config: Uint8Array[]
}

/**
 * tracks reads the tracks of an init segment by ID: their timescales, and
 * the boxes their fragments are read by (the handler, how the samples are
 * decoded, the `trex` defaults).
 */
function tracks(init: Uint8Array): Map<number, Track> | undefined {
	const moov = find(init, 0, init.length, 'moov')
	if (moov === undefined) return undefined
	const v = view(init)
	const trex = new Map<number, Box>()
	const mvex = find(init, moov.off + moov.hdr, moov.end, 'mvex')
	if (mvex !== undefined) {
		for (const x of boxes(init, mvex.off + mvex.hdr, mvex.end)) if (x.type === 'trex') trex.set(v.getUint32(x.off + x.hdr + 4), x)
	}
	const out = new Map<number, Track>()
	for (const trak of boxes(init, moov.off + moov.hdr, moov.end)) {
		if (trak.type !== 'trak') continue
		const tkhd = find(init, trak.off + trak.hdr, trak.end, 'tkhd')
		const mdia = find(init, trak.off + trak.hdr, trak.end, 'mdia')
		if (tkhd === undefined || mdia === undefined) return undefined
		const mdhd = find(init, mdia.off + mdia.hdr, mdia.end, 'mdhd')
		const hdlr = find(init, mdia.off + mdia.hdr, mdia.end, 'hdlr')
		const minf = find(init, mdia.off + mdia.hdr, mdia.end, 'minf')
		const stbl = minf === undefined ? undefined : find(init, minf.off + minf.hdr, minf.end, 'stbl')
		const stsd = stbl === undefined ? undefined : find(init, stbl.off + stbl.hdr, stbl.end, 'stsd')
		if (mdhd === undefined || hdlr === undefined || stsd === undefined) return undefined
		const id = v.getUint32(tkhd.off + tkhd.hdr + (init[tkhd.off + tkhd.hdr] === 1 ? 20 : 12))
		const timescale = v.getUint32(mdhd.off + mdhd.hdr + (init[mdhd.off + mdhd.hdr] === 1 ? 20 : 12))
		const x = trex.get(id)
		const handler = init.subarray(hdlr.off + hdlr.hdr + 8, hdlr.off + hdlr.hdr + 12)
		const entries = init.subarray(stsd.off, stsd.end)
		out.set(id, {
			timescale,
			duration: x === undefined ? 0 : v.getUint32(x.off + x.hdr + 12),
			config: [
				handler,
				String.fromCharCode(...handler) === 'vide' && stsd.hdr === 8 ? sampleEntries(entries) : entries,
				x === undefined ? new Uint8Array() : init.subarray(x.off, x.end),
			],
		})
	}

	return out
}

/**
 * joins is whether fragments under init segment `b` can follow those under
 * `a` in one file, which is known before any fragment is fetched.
 */
export function joins(a: Uint8Array, b: Uint8Array): boolean {
	const x = tracks(a)
	const y = tracks(b)

	return x !== undefined && y !== undefined && compatible(x, y)
}

/** compatible is whether fragments of `b` read the same under the init segment of `a`. */
function compatible(a: Map<number, Track>, b: Map<number, Track>): boolean {
	if (a.size !== b.size) return false
	for (const [id, x] of a) {
		const y = b.get(id)
		if (y === undefined || x.timescale !== y.timescale) return false
		if (!x.config.every((c, i) => same(c, y.config[i]!))) return false
	}

	return true
}

/** Truncated is what the bytes of a lamina cut short say in place of its index. */
export interface Truncated {
	init: Init
	/** Every fragment that begins with a keyframe. */
	keys: Key[]
	/** Where its last whole fragment ends. */
	dataEnd: number
	/** From its first keyframe to where its last sample ends, on any track. */
	seconds: number
}

/**
 * truncated reads a lamina cut short, from all of its bytes: its fragments up
 * to the first that is not whole; undefined when there is none.
 */
export function truncated(b: Bytes): Truncated | undefined {
	const init = parseInit(b)
	const have = init === undefined ? undefined : tracks(init.bytes)
	if (init === undefined || have === undefined) return undefined
	const all = boxes(b)
	const keys: Key[] = []
	let head: Key | undefined
	let dataEnd = 0
	let end = 0
	for (const [i, moof] of all.entries()) {
		const mdat = all[i + 1]
		if (moof.type !== 'moof' || mdat?.type !== 'mdat') continue
		const f = scan(b.subarray(moof.off, mdat.end), have)[0]!
		const video = f.trafs.find((t) => t.track === init.track)
		const time = video?.time ?? 0
		head ??= { time, offset: moof.off }
		if (video !== undefined && startsWithKey(b, moof, init)) keys.push({ time, offset: moof.off })
		dataEnd = mdat.end
		for (const t of f.trafs) end = Math.max(end, (t.time + t.duration) / have.get(t.track)!.timescale)
	}
	if (head === undefined) return undefined
	if (keys.length === 0) keys.push(head)

	return { init, keys, dataEnd, seconds: end - keys[0]!.time / init.timescale }
}

/**
 * startsWithKey is whether a fragment's video begins with a keyframe: what
 * its first sample's slice says, or else its sync flag, which some encoders
 * set on every frame (internal/fmp4's SampleKey).
 */
function startsWithKey(b: Uint8Array, moof: Box, init: Init): boolean {
	const v = view(b)
	const traf = boxes(b, moof.off + moof.hdr, moof.end).find((x) => {
		const tfhd = x.type === 'traf' ? find(b, x.off + x.hdr, x.end, 'tfhd') : undefined
		return tfhd !== undefined && v.getUint32(tfhd.off + tfhd.hdr + 4) === init.track
	})
	if (traf === undefined) return false
	const tfhd = find(b, traf.off + traf.hdr, traf.end, 'tfhd')!
	const trun = find(b, traf.off + traf.hdr, traf.end, 'trun')
	if (trun === undefined) return false
	let p = tfhd.off + tfhd.hdr
	const head = v.getUint32(p) & 0xffffff
	p += 8 + (head & 0x01 ? 8 : 0) + (head & 0x02 ? 4 : 0) + (head & 0x08 ? 4 : 0)
	let size = 0
	if (head & 0x10) {
		size = v.getUint32(p)
		p += 4
	}
	let flags = head & 0x20 ? v.getUint32(p) : (defaultFlags(init) ?? 0)
	p = trun.off + trun.hdr
	const tf = v.getUint32(p) & 0xffffff
	if (v.getUint32(p + 4) === 0) return false
	p += 8
	let data: number | undefined
	if (tf & 0x01) {
		data = moof.off + v.getInt32(p)
		p += 4
	}
	const first = tf & 0x04 ? v.getUint32(p) : undefined
	if (first !== undefined) p += 4
	if (tf & 0x100) p += 4
	if (tf & 0x200) {
		size = v.getUint32(p)
		p += 4
	}
	if (tf & 0x400) flags = v.getUint32(p)
	else if (first !== undefined) flags = first
	const said = data === undefined ? 0 : keyBySlice(b.subarray(data, data + size), init)

	return said === 0 ? (flags & 0x10000) === 0 : said > 0
}

/** defaultFlags is the video track's `trex`'s default sample flags. */
function defaultFlags(init: Init): number | undefined {
	const b = init.bytes
	const v = view(b)
	const moov = find(b, 0, b.length, 'moov')
	const mvex = moov === undefined ? undefined : find(b, moov.off + moov.hdr, moov.end, 'mvex')
	if (mvex === undefined) return undefined
	const trex = boxes(b, mvex.off + mvex.hdr, mvex.end).find((x) => x.type === 'trex' && v.getUint32(x.off + x.hdr + 4) === init.track)

	return trex === undefined ? undefined : v.getUint32(trex.off + trex.hdr + 20)
}

/**
 * keyBySlice is 1 for a sample whose first slice is an IDR (an IRAP, for
 * H.265), -1 for one whose is not, and 0 where it has none this can tell.
 * NAL units are taken to have lengths of four bytes, as every muxer Shale
 * runs writes them.
 */
function keyBySlice(sample: Uint8Array, init: Init): number {
	const h264 = /avc[13]/.test(init.codecs)
	const h265 = /h(vc|ev)1/.test(init.codecs)
	if (!h264 && !h265) return 0
	const v = view(sample)
	for (let p = 0; p + 4 < sample.length; ) {
		const n = v.getUint32(p)
		p += 4
		if (n === 0 || p + n > sample.length) return 0
		const type = h265 ? (sample[p]! >> 1) & 0x3f : sample[p]! & 0x1f
		if (h265 ? type >= 16 && type <= 21 : type === 5) return 1
		if (h265 ? type <= 9 : type === 1) return -1
		p += n
	}

	return 0
}

/** Fragment is where a `moof`'s numbers are, and each `traf`'s time. */
interface Fragment {
	/** Where `mfhd`'s sequence number is. */
	mfhd: number
	trafs: {
		track: number
		/** The `tfdt` box, its decode time, and the duration of its samples. */
		tfdt: Box
		time: number
		duration: number
	}[]
}

/** scan reads every `moof` of a run of fragments. */
function scan(b: Uint8Array, have: Map<number, Track>): Fragment[] {
	const v = view(b)
	const out: Fragment[] = []
	for (const moof of boxes(b)) {
		if (moof.type !== 'moof') continue
		const mfhd = find(b, moof.off + moof.hdr, moof.end, 'mfhd')
		if (mfhd === undefined) throw new Error('a fragment without its mfhd')
		const f: Fragment = { mfhd: mfhd.off + mfhd.hdr + 4, trafs: [] }
		for (const traf of boxes(b, moof.off + moof.hdr, moof.end)) {
			if (traf.type !== 'traf') continue
			const tfhd = find(b, traf.off + traf.hdr, traf.end, 'tfhd')
			const tfdt = find(b, traf.off + traf.hdr, traf.end, 'tfdt')
			if (tfhd === undefined || tfdt === undefined) throw new Error('a fragment without its tfhd or tfdt')
			const p = tfhd.off + tfhd.hdr
			const flags = v.getUint32(p) & 0xffffff
			const track = v.getUint32(p + 4)
			if (!have.has(track)) throw new Error('a fragment of a track its init segment does not have')
			// Data offsets from anywhere but the moof would point elsewhere once moved.
			if (flags & 0x01) throw new Error('a fragment with an absolute data offset')
			let q = p + 8
			if (flags & 0x02) q += 4
			const fallback = flags & 0x08 ? v.getUint32(q) : (have.get(track)?.duration ?? 0)
			let duration = 0
			for (const trun of boxes(b, traf.off + traf.hdr, traf.end)) {
				if (trun.type !== 'trun') continue
				const r = trun.off + trun.hdr
				const tf = v.getUint32(r) & 0xffffff
				const n = v.getUint32(r + 4)
				let s = r + 8 + (tf & 0x01 ? 4 : 0) + (tf & 0x04 ? 4 : 0)
				if (!(tf & 0x100)) {
					duration += n * fallback
					continue
				}
				const step = 4 * (1 + (tf & 0x200 ? 1 : 0) + (tf & 0x400 ? 1 : 0) + (tf & 0x800 ? 1 : 0))
				for (let k = 0; k < n; k++, s += step) duration += v.getUint32(s)
			}
			f.trafs.push({ track, tfdt, time: readTime(b, tfdt), duration })
		}
		out.push(f)
	}

	return out
}

function readTime(b: Uint8Array, tfdt: Box): number {
	const p = tfdt.off + tfdt.hdr
	const v = view(b)

	return b[p] === 1 ? Number(v.getBigUint64(p + 4)) : v.getUint32(p + 4)
}

function writeTime(b: Uint8Array, tfdt: Box, time: number): void {
	const p = tfdt.off + tfdt.hdr
	const v = view(b)
	if (b[p] === 1) {
		v.setBigUint64(p + 4, BigInt(time))
		return
	}
	// A 32-bit tfdt holds 13 hours at 90 kHz; growing the box would move the samples.
	if (time > 0xffffffff) throw new Error('the range is too long for this recording to export in one file')
	v.setUint32(p + 4, time)
}

/**
 * header is the init segment of the export. `mvhd`'s creation time is the
 * wall clock time of the first sample, in ms. An `empty_moov` says nothing
 * of how long the fragments are, and a player that guesses from the first
 * few guesses short, so an `mehd` says it: the longest track's end (`end`,
 * in each track's ticks). The durations in `mvhd`, `tkhd` and `mdhd` are of
 * the samples in `moov` alone (ISO/IEC 14496-12), which has none, so they
 * are 0: AVFoundation adds the fragments to them, and would show the file
 * twice as long.
 */
function header(src: Uint8Array, at: number, end: Map<number, number>): Uint8Array {
	const init = src.slice()
	const v = view(init)
	const moov = find(init, 0, init.length, 'moov')
	const mvhd = moov === undefined ? undefined : find(init, moov.off + moov.hdr, moov.end, 'mvhd')
	if (moov === undefined || mvhd === undefined) return init
	/** put writes a field that is 64 bits in a version 1 box and 32 in a version 0. */
	const put = (box: Box, v0: number, v1: number, n: number): void => {
		const q = box.off + box.hdr
		if (init[q] === 1) v.setBigUint64(q + v1, BigInt(n))
		else v.setUint32(q + v0, Math.min(n, 0xffffffff))
	}
	const p = mvhd.off + mvhd.hdr
	const timescale = v.getUint32(p + (init[p] === 1 ? 20 : 12))
	put(mvhd, 4, 4, Math.floor(at / 1000) + epoch1904)
	let duration = 0
	for (const trak of boxes(init, moov.off + moov.hdr, moov.end)) {
		if (trak.type !== 'trak') continue
		const tkhd = find(init, trak.off + trak.hdr, trak.end, 'tkhd')
		const mdia = find(init, trak.off + trak.hdr, trak.end, 'mdia')
		const mdhd = mdia === undefined ? undefined : find(init, mdia.off + mdia.hdr, mdia.end, 'mdhd')
		if (tkhd === undefined || mdhd === undefined) continue
		const id = v.getUint32(tkhd.off + tkhd.hdr + (init[tkhd.off + tkhd.hdr] === 1 ? 20 : 12))
		const q = mdhd.off + mdhd.hdr
		const scale = v.getUint32(q + (init[q] === 1 ? 20 : 12))
		put(tkhd, 20, 28, 0)
		put(mdhd, 16, 24, 0)
		duration = Math.max(duration, Math.round(((end.get(id) ?? 0) / scale) * timescale))
	}
	put(mvhd, 16, 24, 0)

	const mvex = find(init, moov.off + moov.hdr, moov.end, 'mvex')
	if (mvex === undefined) return init
	const mehd = find(init, mvex.off + mvex.hdr, mvex.end, 'mehd')
	if (mehd !== undefined) {
		const q = mehd.off + mehd.hdr
		if (init[q] === 1) v.setBigUint64(q + 4, BigInt(duration))
		else v.setUint32(q + 4, Math.min(duration, 0xffffffff))
		return init
	}
	// A version 1 `mehd` first in `mvex`; the boxes around it grow by its size.
	const box = new Uint8Array(20)
	const w = view(box)
	w.setUint32(0, 20)
	box.set([0x6d, 0x65, 0x68, 0x64, 1], 4)
	w.setBigUint64(12, BigInt(duration))
	for (const x of [moov, mvex]) {
		if (x.hdr === 16) v.setBigUint64(x.off + 8, BigInt(x.end - x.off + 20))
		else v.setUint32(x.off, x.end - x.off + 20)
	}
	const cut = mvex.off + mvex.hdr

	return concat([init.subarray(0, cut), box, init.subarray(cut)])
}

function setUint32(b: Uint8Array, at: number, n: number): void {
	view(b).setUint32(at, n)
}

function view(b: Uint8Array): DataView {
	return new DataView(b.buffer, b.byteOffset, b.byteLength)
}

function same(a: Uint8Array, b: Uint8Array): boolean {
	if (a.length !== b.length) return false
	for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false

	return true
}
