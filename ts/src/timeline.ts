/**
 * The timeline as the console reads it (§19): whole, and never empty while it
 * is read again.
 *
 * An answer holds a thousand laminae, oldest first, and says where the next
 * goes on; a day of one camera is several of those, so a reader that stops at
 * the first lost the newest part of the day. `readTimeline` follows them, a
 * slice of the range at a time, so what a bound leaves out is some of a slice
 * and not the end of the day.
 *
 * `useTimeline` keeps what it read while the window moves: the axis draws the
 * old answer under the new window until the new one is here, and a window
 * that only follows the clock reads its last minutes again rather than all of
 * it. The whole is read again every ten minutes, since a lamina's URL carries
 * a token that ends (`read_token_ttl`, an hour).
 *
 * @module
 */

import { create } from '@bufbuild/protobuf'
import { timestampFromMs } from '@bufbuild/protobuf/wkt'
import type { Transport } from '@connectrpc/connect'
import { useCallback, useEffect, useRef, useState } from 'react'

import { TimelineSourceSchema, type TimelineGap, type TimelineLamina, type TimelineSource } from '../gen/shale/lamina_svc_pb.js'

import { app } from './client.js'
import { useSurfaces } from './surface.js'
import { byId, date, hex } from './ui.js'

const MINUTE = 60_000
const HOUR = 60 * MINUTE

/** A slice of a range is read as one run of answers, each up to PAGES of them. */
const SLICE = 6 * HOUR
const PAGES = 10
const SIZE = 1000

/** TAIL is how far back a window that follows the clock reads again. */
const TAIL = 5 * MINUTE
/** WHOLE is how often all of a window is read again. */
const WHOLE = 10 * MINUTE

/** Of is whose timeline: one camera's, or every camera's of a set. */
export type Of = { readonly source: Uint8Array } | { readonly set: Uint8Array }

/** Read is a range of the timeline, all its answers together. */
export interface Read {
	readonly from: number
	readonly to: number
	/** By ordinal, each camera once. */
	readonly sources: TimelineSource[]
	/** There was more than is read here: some of the range is not in `sources`. */
	readonly cut: boolean
}

const ms = (v: Parameters<typeof date>[0]): number => date(v)?.getTime() ?? 0

/** readTimeline reads a range, following every answer's `next`. */
export async function readTimeline(transport: Transport, of: Of, from: number, to: number): Promise<Read> {
	// A playhead falls between milliseconds, which a Timestamp is not made of.
	from = Math.floor(from)
	to = Math.ceil(to)
	const lamina = app(transport).lamina
	const which = 'source' in of ? { source: byId(of.source) } : { set: byId(of.set) }
	const slices: Array<[number, number]> = []
	for (let a = from; a < to; a += SLICE) slices.push([a, Math.min(to, a + SLICE)])
	let cut = false
	const read = await Promise.all(
		slices.map(async ([a, b]) => {
			const pages: TimelineSource[][] = []
			let after = ''
			for (let i = 0; i < PAGES; i++) {
				const r = await lamina.timeline({ ...which, dateFrom: timestampFromMs(a), dateTo: timestampFromMs(b), size: SIZE, after })
				pages.push(r.sources)
				after = r.next
				if (after === '') return pages
			}
			cut = true

			return pages
		}),
	)

	return { from, to, sources: together(read.flat()), cut }
}

/** together is each camera's part of every answer as one, a lamina two answers name once. */
function together(answers: TimelineSource[][]): TimelineSource[] {
	const out = new Map<string, { source: TimelineSource; laminae: Map<string, TimelineLamina>; gaps: TimelineGap[] }>()
	for (const sources of answers) {
		for (const s of sources) {
			const k = hex(s.sourceId)
			let v = out.get(k)
			if (v === undefined) out.set(k, (v = { source: s, laminae: new Map(), gaps: [] }))
			for (const l of s.laminae) v.laminae.set(hex(l.laminaId), l)
			v.gaps.push(...s.gaps)
		}
	}

	return [...out.values()]
		.sort((a, b) => a.source.ordinal - b.source.ordinal)
		.map((v) =>
			create(TimelineSourceSchema, {
				sourceId: v.source.sourceId,
				ordinal: v.source.ordinal,
				laminae: [...v.laminae.values()].sort((a, b) => ms(a.dateStarted) - ms(b.dateStarted)),
				gaps: v.gaps,
			}),
		)
}

/**
 * follow is what was read with its end read again: of the old, what lies
 * before the new, and the new. A lamina that was open then is told once, as
 * the new says it.
 */
export function follow(old: Read, tail: Read): Read {
	// A segment that was still being stored, and is a lamina now.
	const stored = new Set(tail.sources.flatMap((s) => s.laminae.map((l) => `${hex(s.sourceId)}/${ms(l.dateStarted)}`)))
	const before = old.sources.map((s) =>
		create(TimelineSourceSchema, {
			sourceId: s.sourceId,
			ordinal: s.ordinal,
			laminae: s.laminae.filter((l) => ms(l.dateStarted) < tail.from && (l.dateEnded === undefined || ms(l.dateEnded) <= tail.from)),
			gaps: s.gaps.filter((g) => ms(g.dateFrom) < tail.from && !stored.has(`${hex(s.sourceId)}/${ms(g.dateFrom)}`)).map((g) => (ms(g.dateTo) <= tail.from ? g : { ...g, dateTo: timestampFromMs(tail.from) })),
		}),
	)

	return { from: old.from, to: tail.to, sources: together([before, tail.sources]), cut: old.cut || tail.cut }
}

/** Timeline is the window as last read, and whether a newer one is on its way. */
export interface Timeline {
	readonly data: Read | undefined
	readonly loading: boolean
	/** What the last read failed with, until one succeeds. */
	readonly error: unknown
	/** When `data` was read. */
	readonly asOf: number | undefined
}

/**
 * useTimeline reads a window and keeps it read: `to` moves with the clock for
 * a window that follows it, and stands still for one that does not.
 */
export function useTimeline(of: Of, from: number, to: number): Timeline {
	const transport = useSurfaces().sessions.tenant?.session.transport
	const [at, setAt] = useState<Timeline>({ data: undefined, loading: true, error: undefined, asOf: undefined })
	const held = useRef<{ who: string; data: Read; whole: number } | undefined>(undefined)
	const gen = useRef(0)
	const [again, setAgain] = useState(0)
	const who = 'source' in of ? `source/${hex(of.source)}` : `set/${hex(of.set)}`
	const read = useCallback(
		async (t: Transport): Promise<void> => {
			const n = ++gen.current
			const h = held.current?.who === who ? held.current : undefined
			setAt((v) => ({ ...v, data: h?.data, loading: true }))
			// The clock moved and nothing else did: the last minutes alone.
			const ends = h !== undefined && Date.now() - h.whole < WHOLE && !h.data.cut && from >= h.data.from && to >= h.data.to && h.data.to - TAIL > from
			try {
				const got = ends ? follow(h.data, await readTimeline(t, of, h.data.to - TAIL, to)) : await readTimeline(t, of, from, to)
				if (n !== gen.current) return
				held.current = { who, data: got, whole: ends ? h.whole : Date.now() }
				setAt({ data: got, loading: false, error: undefined, asOf: Date.now() })
			} catch (err) {
				if (n === gen.current) setAt((v) => ({ ...v, loading: false, error: err }))
			}
		},
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[who, from, to],
	)
	useEffect(() => {
		if (transport !== undefined) void read(transport)
	}, [transport, read, again])
	// A window that stands still is read again for what changed in it and for
	// fresh tokens; one that failed, sooner.
	useEffect(() => {
		const t = setTimeout(() => setAgain((n) => n + 1), at.error !== undefined ? 10_000 : WHOLE)

		return () => clearTimeout(t)
	}, [at])

	return at
}
