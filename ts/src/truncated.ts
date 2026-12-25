/**
 * Truncated: what a lamina cut short says of itself in place of its index
 * (§15). Its producer died before it could write one, so the file may end
 * inside a fragment, and the timeline has only an estimate, by its size, of
 * when it ended. Where it really ends is its last whole fragment: a `moof`
 * with all of its `mdat`. The Control Plane's export finds the same
 * (internal/mp4export/truncated.go).
 *
 * `truncated` reads that from all of the bytes, for an export, which takes
 * them anyway. `openCut` is for the player, which does not: it looks for a
 * `moof` in the file's tail and reads on from there to the last whole one,
 * and finds the keyframe of a moment by where the file's rate puts it. Each
 * is a few reads of a megabyte or less, whatever the lamina's size, and none
 * of them is kept.
 *
 * @module
 */

import { scan, tracks, view, type Fragment, type Track } from './export.js'
import { boxes, concat, find, parseInit, type Box, type Bytes, type Init, type Key } from './fmp4.js'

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

/** Whole is a fragment that is all there. */
interface Whole {
	/** Where its `moof` begins, and where its `mdat` ends. */
	offset: number
	end: number
	/** Its video's decode time, in ticks; undefined for one without video. */
	time: number | undefined
	/** Whether its video begins with a keyframe. */
	key: boolean
	/** Where its last sample ends, on any track, in seconds of the session. */
	until: number
}

/**
 * wholes is the fragments that are all in `b`, whose first byte is the
 * file's `base`th, from the box that begins at `at` on.
 */
function wholes(b: Bytes, base: number, at: number, init: Init, have: Map<number, Track>): Whole[] {
	const out: Whole[] = []
	const all = boxes(b, at)
	for (const [i, moof] of all.entries()) {
		const mdat = all[i + 1]
		if (moof.type !== 'moof' || mdat?.type !== 'mdat') continue
		let f: Fragment
		try {
			f = scan(b.subarray(moof.off, mdat.end), have)[0]!
		} catch {
			// No fragment of this recording: what plays ends before it.
			break
		}
		const video = f.trafs.find((t) => t.track === init.track)
		out.push({
			offset: base + moof.off,
			end: base + mdat.end,
			time: video?.time,
			key: video !== undefined && startsWithKey(b, moof, init),
			until: Math.max(0, ...f.trafs.map((t) => (t.time + t.duration) / have.get(t.track)!.timescale)),
		})
	}

	return out
}

/**
 * truncated reads a lamina cut short, from all of its bytes: its fragments up
 * to the first that is not whole; undefined when there is none.
 */
export function truncated(b: Bytes): Truncated | undefined {
	const init = parseInit(b)
	const have = init === undefined ? undefined : tracks(init.bytes)
	if (init === undefined || have === undefined) return undefined
	const all = wholes(b, 0, 0, init, have)
	const head = all[0]
	if (head === undefined) return undefined
	const keys = all.filter((f) => f.key).map((f) => ({ time: f.time!, offset: f.offset }))
	if (keys.length === 0) keys.push({ time: head.time ?? 0, offset: head.offset })

	return { init, keys, dataEnd: all.at(-1)!.end, seconds: Math.max(...all.map((f) => f.until)) - keys[0]!.time / init.timescale }
}

/** Cut is a lamina cut short, opened to play: `keys` has its first keyframe alone. */
export interface Cut extends Truncated {
	/** keyAt finds the keyframe at or before a moment, in seconds from the first. */
	keyAt(seconds: number): Promise<Key>
}

/** The first read of the head and of the tail: several fragments, as producers write them. */
const EDGE = 256 << 10
/** One read on the way to a moment: some seconds of a camera. */
const WINDOW = 1 << 20
/** An init segment, or a first keyframe, further in than this is not looked for. */
const HEAD = 4 << 20

/**
 * openCut reads what plays of a lamina cut short, `size` bytes long, by
 * `read`, which answers the bytes `from` until just before `to`. Undefined is
 * a file with no whole fragment, or that is no fragmented MP4: nothing of it
 * plays. A failure to read is thrown.
 */
export async function openCut(read: (from: number, to: number) => Promise<Bytes>, size: number): Promise<Cut | undefined> {
	let init: Init | undefined
	let have: Map<number, Track> | undefined
	let head: Whole[] = []
	for (let n = EDGE; ; n *= 2) {
		const to = Math.min(size, n)
		const b = await read(0, to)
		// The bytes read are not kept for the few of them that are the init segment's.
		init = parseInit(b)
		if (init !== undefined) init = { ...init, bytes: concat([init.bytes]) }
		have = init === undefined ? undefined : tracks(init.bytes)
		if (init !== undefined && have !== undefined) head = wholes(b, 0, 0, init, have)
		if (to === size || head.some((f) => f.key) || (n >= HEAD && (init === undefined || head.length > 0))) break
	}
	const start = head[0]
	if (init === undefined || have === undefined || start === undefined) return undefined
	const { timescale } = init
	const key = head.find((f) => f.key) ?? start
	const first: Key = { time: key.time ?? 0, offset: key.offset }
	const zero = first.time / timescale
	const at = (f: Whole): number => f.time! / timescale - zero

	/** within is the whole fragments between two places, `from` being where one begins or any place at all. */
	const within = async (from: number, to: number, aligned: boolean): Promise<Whole[]> => {
		const b = await read(from, to)
		const p = aligned ? 0 : sync(b)

		return p < 0 ? [] : wholes(b, from, p, init, have)
	}

	let last: Whole[] = []
	for (let n = EDGE; last.length === 0; n *= 2) {
		const from = Math.max(start.offset, size - n)
		last = await within(from, size, from === start.offset)
	}
	const dataEnd = last.at(-1)!.end
	const seconds = Math.max(...last.map((f) => f.until)) - zero

	/** before is the last keyframe that begins before a place. */
	const before = async (to: number): Promise<Key> => {
		for (let n = WINDOW; to > first.offset; ) {
			const from = Math.max(first.offset, to - n)
			const all = await within(from, to, from === first.offset)
			const k = all.findLast((f) => f.key)
			if (k !== undefined) return { time: k.time!, offset: k.offset }
			if (from === first.offset) break
			// None whole in it: one larger than it.
			if (all.length > 0) to = all[0]!.offset
			else n *= 2
		}

		return first
	}

	const keyAt = async (rel: number): Promise<Key> => {
		// The moment is between two places a fragment begins at, and when they are.
		let lo = { offset: first.offset, at: 0 }
		let hi = { offset: dataEnd, at: seconds }
		for (let i = 0; lo.offset < hi.offset; i++) {
			// By the rate between them, and where that does not lead there, by halves.
			const share = i < 4 && hi.at > lo.at ? Math.min(1, Math.max(0, (rel - lo.at) / (hi.at - lo.at))) : 0.5
			const guess = Math.floor(lo.offset + share * (hi.offset - lo.offset) - WINDOW / 2)
			const from = Math.max(lo.offset, Math.min(guess, hi.offset - WINDOW))
			let to = from
			let all: Whole[] = []
			for (let n = WINDOW; all.length === 0 && to < hi.offset; n *= 2) {
				to = Math.min(hi.offset, from + n)
				all = (await within(from, to, from === lo.offset)).filter((f) => f.time !== undefined)
			}
			const a = all[0]
			const z = all.at(-1)
			if (a === undefined || z === undefined) {
				if (from === lo.offset) break
				hi = { ...hi, offset: from }
			} else if (at(a) > rel && from > lo.offset) hi = { offset: a.offset, at: at(a) }
			else if (z.until - zero <= rel && to < hi.offset) lo = { offset: z.end, at: z.until - zero }
			else {
				const k = all.findLast((f) => f.key && at(f) <= rel)
				return k !== undefined ? { time: k.time!, offset: k.offset } : before(a.offset)
			}
		}

		return before(lo.offset)
	}

	return { init, keys: [first], dataEnd, seconds, keyAt }
}

/**
 * sync is where the first fragment begins in bytes from anywhere in a file,
 * or -1: a `moof` whose first box is its `mfhd`, which is 16 bytes long, and
 * its next a `traf`. Coded media does not hold those by chance.
 */
function sync(b: Uint8Array): number {
	const v = view(b)
	const is = (p: number, type: string): boolean => p + 4 <= b.length && [...type].every((c, i) => b[p + i] === c.charCodeAt(0))
	for (let p = b.indexOf(0x6d, 4); p >= 0; p = b.indexOf(0x6d, p + 1)) {
		if (is(p, 'moof') && is(p + 8, 'mfhd') && is(p + 24, 'traf') && v.getUint32(p + 4) === 16) return p - 4
	}

	return -1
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
