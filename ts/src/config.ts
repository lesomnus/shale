/**
 * What of a video track's sample entries its samples are decoded by, so that
 * an export can tell a change of the encoder that one init segment still
 * describes from one it does not. The Control Plane's export decides by the
 * same rule (internal/mp4export/config.go); keep the two together.
 *
 * @module
 */

import { boxes, concat } from './fmp4.js'

/** A VisualSampleEntry's fields, before its boxes. */
const fields = 78

/**
 * sampleEntries is a video track's `stsd`, to compare with another's: without
 * what only describes the stream. That is `btrt`, the bitrate, and the frame
 * rate an H.264 SPS states in its VUI (ISO/IEC 14496-10, E.2.1), which no
 * slice is decoded by; samples are timed by the fragments. A camera set from
 * 25 to 30 fps changes nothing else. What it cannot read it compares as it is.
 */
export function sampleEntries(stsd: Uint8Array): Uint8Array {
	if (stsd.length < 16) return stsd
	const out: Uint8Array[] = [stsd.subarray(8, 16)]
	const add = (type: string, b: Uint8Array): void => {
		out.push(new TextEncoder().encode(type), uint32(b.length), b)
	}
	let at = 16
	for (const entry of boxes(stsd, at)) {
		let off = entry.off + entry.hdr + fields
		if (off > entry.end) return stsd
		add(entry.type, stsd.subarray(entry.off + entry.hdr, off))
		for (const x of boxes(stsd, off, entry.end)) {
			off = x.end
			if (x.type === 'btrt') continue
			const b = stsd.subarray(x.off + x.hdr, x.end)
			add(x.type, x.type === 'avcC' ? avcConfig(b) : b)
		}
		if (off !== entry.end) return stsd
		at = entry.end
	}

	return at === stsd.length ? concat(out) : stsd
}

/** avcConfig is an `avcC` with each SPS as spsDecoding has it. */
function avcConfig(b: Uint8Array): Uint8Array {
	if (b.length < 6) return b
	const out: Uint8Array[] = [b.subarray(0, 6)]
	let at = 6
	for (let i = b[5]! & 31; i > 0; i--) {
		if (at + 2 > b.length) return b
		const n = (b[at]! << 8) | b[at + 1]!
		at += 2
		if (at + n > b.length) return b
		const sps = spsDecoding(b.subarray(at, at + n))
		out.push(uint32(sps.length), sps)
		at += n
	}

	return concat([...out, b.subarray(at)])
}

/**
 * spsDecoding is an H.264 SPS's bits, one to a byte, without the VUI's timing
 * info; the SPS itself where it has no VUI or does not read as one.
 */
function spsDecoding(sps: Uint8Array): Uint8Array {
	const bits: number[] = []
	let zeros = 0
	for (const x of sps) {
		if (zeros >= 2 && x === 3) {
			// Emulation prevention.
			zeros = 0
			continue
		}
		zeros = x === 0 ? zeros + 1 : 0
		for (let i = 7; i >= 0; i--) bits.push((x >> i) & 1)
	}
	// What follows the last 1, the stop bit, is padding.
	const end = bits.lastIndexOf(1)
	if (end < 0) return sps
	bits.length = end

	let at = 0
	let bad = false
	const u = (n: number): number => {
		if (at + n > bits.length) {
			at = bits.length
			bad = true
			return 0
		}
		let v = 0
		for (const stop = at + n; at < stop; at++) v = v * 2 + bits[at]!
		return v
	}
	/** An Exp-Golomb code. */
	const ue = (): number => {
		let n = 0
		while (u(1) === 0) {
			if (++n > 32) bad = true
			if (bad) return 0
		}
		return 2 ** n - 1 + u(n)
	}
	const se = (): number => {
		const v = ue()
		return v % 2 === 1 ? (v + 1) / 2 : -v / 2
	}

	u(8)
	const profile = u(8)
	u(16)
	ue()
	if ([100, 110, 122, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135].includes(profile)) {
		const chroma = ue()
		if (chroma === 3) u(1)
		ue()
		ue()
		u(1)
		if (u(1) === 1) {
			// Scaling matrices.
			for (let i = 0; i < (chroma === 3 ? 12 : 8); i++) {
				if (u(1) === 0) continue
				let next = 8
				for (let j = 0; j < (i < 6 ? 16 : 64) && next !== 0; j++) next = (next + se() + 256) & 255
			}
		}
	}
	ue()
	const order = ue() // pic_order_cnt_type
	if (order === 0) ue()
	else if (order === 1) {
		u(1)
		ue()
		ue()
		for (let n = ue(); n > 0 && !bad; n--) ue()
	}
	ue()
	u(1)
	ue()
	ue()
	if (u(1) === 0) u(1) // frame_mbs_only_flag
	u(1)
	if (u(1) === 1) for (let i = 0; i < 4; i++) ue() // cropping
	if (u(1) === 0) return sps // vui_parameters_present_flag
	if (u(1) === 1 && u(8) === 255) u(32) // aspect ratio
	if (u(1) === 1) u(1) // overscan
	if (u(1) === 1) {
		// Video signal type.
		u(4)
		if (u(1) === 1) u(24)
	}
	if (u(1) === 1) {
		// Chroma location.
		ue()
		ue()
	}
	const timing = at
	if (u(1) === 1) u(65)
	if (bad) return sps

	return Uint8Array.from([...bits.slice(0, timing), ...bits.slice(at)])
}

function uint32(n: number): Uint8Array {
	const b = new Uint8Array(4)
	new DataView(b.buffer).setUint32(0, n)

	return b
}
