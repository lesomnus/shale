/**
 * Playback: one camera at any moment (§40). The laminae `Timeline` names and
 * the relay's recent window are fragmented MP4 that the browser's Media
 * Source Extensions play as they are (§23.1, §39.4): a moment picked on the
 * axis becomes a Range from the keyframe its lamina's index names, the
 * fragments stream in ahead of the playhead, the next lamina follows, and
 * the last minutes come from the relay until the playhead reaches now and
 * the player hands over to live. A range of the axis exports as one MP4:
 * one init segment and the fragments between two keyframes, each placed on
 * the wall clock. The Control Plane streams it as a download where exports
 * are enabled; elsewhere the page joins it.
 *
 * @module
 */

import { timestampFromMs } from '@bufbuild/protobuf/wkt'
import { Code, ConnectError } from '@connectrpc/connect'
import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'

import { key } from '@lesomnus/payday/store'

import { GapReason, LaminaService, ReadState, type TimelineLamina, type TimelineSource } from '../gen/shale/lamina_svc_pb.js'
import type { LiveSource } from '../gen/shale/set_svc_pb.js'
import type { Source } from '../gen/shale/set_pb.js'
import { SetService, SourceService } from '../gen/shale/set_svc_pb.js'

import { Apart, admit, join, joins, split, type Part, type Piece } from './export.js'
import { fragmentTime, indexSize, parseIndex, parseInit, type Bytes, type Init, type Key } from './fmp4.js'
import { useLive, useWhep, type Status } from './live.js'
import { PickSet, gapClass, gapTitle, runs, runClass, runTitle, unhex } from './segments.js'
import { On, useSurfaces } from './surface.js'
import { readTimeline, useTimeline } from './timeline.js'
import { openCut, truncated, type Cut } from './truncated.js'
import { Badge, Err, Loading, NoSuch, Stale, absent, byId, clock, date, hex, isId, sameId, useCall, usePolled } from './ui.js'

export function Playback(props: { set: string | undefined; source: string | undefined; query: string }): ReactNode {
	const ok = (props.set === undefined || isId(props.set)) && (props.source === undefined || isId(props.source))

	return (
		<>
			<h1>Playback</h1>
			<p className="lede">A camera at any moment: what is stored, what the relay still holds of the last minutes, and live at the end of it. A range of the axis downloads as one MP4.</p>
			<On surface="tenant" note="Recordings are a tenant's: sign in to the tenant API.">
				{props.set === undefined ? (
					<PickSet to="playback" />
				) : !ok ? (
					<NoSuch what="camera">
						<PickSet to="playback" />
					</NoSuch>
				) : (
					<OfSet key={props.set} id={unhex(props.set)} source={props.source === undefined ? undefined : unhex(props.source)} query={props.query} />
				)}
			</On>
		</>
	)
}

function OfSet(props: { id: Uint8Array; source: Uint8Array | undefined; query: string }): ReactNode {
	const set = usePolled(SetService.method.get, { ref: byId(props.id) }, 15_000)
	const sources = usePolled(SourceService.method.list, { filters: [{ set: byId(props.id) }], size: 200 }, 15_000)
	const live = useLive(props.id)
	const elsewhere = (
		<NoSuch what="set">
			<PickSet to="playback" />
		</NoSuch>
	)
	if (set.state === 'error' && set.data === undefined) return absent(set.error) ? elsewhere : <Err error={set.error} />
	if (sources.state === 'error' && sources.data === undefined) return absent(sources.error) ? elsewhere : <Err error={sources.error} />
	if (set.data === undefined || sources.data === undefined) return <Loading />
	const cameras = [...sources.data.items].sort((a, b) => a.ordinal - b.ordinal)
	if (cameras.length === 0) return <p className="empty">This set has no camera yet.</p>
	const picked = props.source === undefined ? cameras[0] : cameras.find((v) => sameId(v.id, props.source))
	const feed = live.sources?.find((v) => sameId(v.sourceId, picked?.id))
	const at = `#/playback/${hex(props.id)}`

	return (
		<>
			<h2>
				{set.data.alias}
				<span className="dim"> · </span>
				<select
					value={picked === undefined ? '' : hex(picked.id)}
					onChange={(e) => {
						// The same moment of the other camera: the query goes along,
						// as the deck last wrote it into the address.
						const q = location.hash.split('?', 2)[1]
						location.hash = `${at}/${e.target.value}${q === undefined ? '' : `?${q}`}`
					}}
					aria-label="camera"
				>
					{picked === undefined && <option value="">pick a camera…</option>}
					{cameras.map((v) => (
						<option key={key(v.id)} value={hex(v.id)}>
							{v.alias} #{v.ordinal}
						</option>
					))}
				</select>
			</h2>
			{picked === undefined ? <NoSuch what="camera of this set" /> : <Deck key={hex(picked.id)} at={`${at}/${hex(picked.id)}`} source={picked} live={feed} refresh={live.refresh} query={props.query} />}
		</>
	)
}

const SECOND = 1000
const MINUTE = 60 * SECOND
const HOUR = 60 * MINUTE
const DAY = 24 * HOUR
const SPANS: ReadonlyArray<{ ms: number; label: string; word: string }> = [
	{ ms: 5 * MINUTE, label: '5 min', word: '5m' },
	{ ms: 15 * MINUTE, label: '15 min', word: '15m' },
	{ ms: HOUR, label: '1 h', word: '1h' },
	{ ms: 6 * HOUR, label: '6 h', word: '6h' },
	{ ms: DAY, label: '24 h', word: '24h' },
]

/**
 * Place is where the deck stands, and what its address says: `at` the
 * playhead, or `live`; `span` how much the axis shows; `to` where it ends,
 * when that is not now. Moments are written in UTC, so an address opened in
 * another time zone is the same moment.
 */
interface Place {
	readonly at: number | 'live' | undefined
	readonly span: number
	/** The end of the axis; undefined for one that follows the clock. */
	readonly to: number | undefined
}

export function placeOf(query: string, now: number): Place {
	const q = new URLSearchParams(query)
	const moment = (v: string | null): number | undefined => {
		const t = v === null ? NaN : Date.parse(v)

		return Number.isFinite(t) && t > 0 && t <= now + MINUTE ? t : undefined
	}
	const span = SPANS.find((s) => s.word === q.get('span'))?.ms ?? HOUR
	const at = q.get('at') === 'live' ? 'live' : moment(q.get('at'))
	let to = moment(q.get('to'))
	// A moment alone, as somebody would write one: the axis around it.
	if (typeof at === 'number' && (to ?? now) - span > at) to = Math.min(now, at + span / 2)
	if (to !== undefined && to < now - span * NEAR) return { at, span, to }

	return { at, span, to: undefined }
}

export function queryOf(p: Place): string {
	const iso = (ms: number): string => new Date(ms).toISOString().replace(/\.\d+Z$/, 'Z')
	const out = [`span=${SPANS.find((s) => s.ms === p.span)?.word ?? '1h'}`]
	if (p.to !== undefined) out.unshift(`to=${iso(p.to)}`)
	if (p.at !== undefined) out.unshift(`at=${p.at === 'live' ? 'live' : iso(p.at)}`)

	return out.join('&')
}

/** An axis that ends this near now, as a share of what it shows, follows the clock. */
const NEAR = 0.02

type Mode = 'idle' | 'playback' | 'live'

/** local is a moment as `<input type="datetime-local">` takes one: the browser's own clock. */
function local(ms: number): string {
	const d = new Date(ms)
	const two = (n: number): string => String(n).padStart(2, '0')

	return `${String(d.getFullYear()).padStart(4, '0')}-${two(d.getMonth() + 1)}-${two(d.getDate())}T${two(d.getHours())}:${two(d.getMinutes())}:${two(d.getSeconds())}`
}

/** zone is the browser's time zone as it is on a day, since a zone's offset moves with the year. */
function zone(ms: number): string {
	try {
		return new Intl.DateTimeFormat(undefined, { timeZoneName: 'short' }).formatToParts(ms).find((p) => p.type === 'timeZoneName')?.value ?? ''
	} catch {
		return ''
	}
}

/** Deck is the player of one camera: the axis, the video, the controls. */
function Deck(props: { source: Source; live: LiveSource | undefined; refresh: () => void; at: string; query: string }): ReactNode {
	const surfaces = useSurfaces()
	const sandbox = surfaces.mode.kind === 'sandbox'
	const transport = surfaces.sessions.tenant?.session.transport
	const [now, setNow] = useState(() => Date.now())
	useEffect(() => {
		const t = setInterval(() => setNow(Date.now()), 30_000)

		return () => clearInterval(t)
	}, [])
	const first = useMemo(() => placeOf(props.query, Date.now()), [])
	const [span, setSpan] = useState(first.span)
	/** Where the axis ends; undefined follows the clock. */
	const [end, setEnd] = useState(first.to)
	const to = end ?? now
	const from = to - span
	const tl = useTimeline({ source: props.source.id }, from, to)
	const video = useRef<HTMLVideoElement>(null)
	const engine = useRef<Engine | null>(null)
	const [mode, setMode] = useState<Mode>('idle')
	const [status, setStatus] = useState<Status>({ tone: 'dim', text: 'pick a moment on the axis' })
	const [head, setHead] = useState<number | undefined>(undefined)
	const [paused, setPaused] = useState(true)
	const [mark, setMark] = useState<{ a: number | undefined; b: number | undefined }>({ a: undefined, b: undefined })
	const [exporting, setExporting] = useState<string | undefined>(undefined)
	const [exported, setExported] = useState<{ text: string; detail?: string } | undefined>(undefined)
	const [refused, setRefused] = useState<string | undefined>(undefined)
	// The files a range across a change of the encoder downloads as.
	const [parts, setParts] = useState<Part[]>([])
	// Where recordings cut short were found to end, of which the timeline has an estimate.
	const [ends, setEnds] = useState<ReadonlyMap<string, number>>(() => new Map(found))
	const exportLink = useCall(LaminaService.method.export)
	const strip = tl.data?.sources[0]

	/** Whether the deck went to the place its address came with. */
	const started = useRef(false)

	/** look reads a range of this camera's timeline, for a moment the axis does not hold. */
	const look = useCallback(
		async (a: number, b: number): Promise<TimelineSource | undefined> => {
			if (transport === undefined) return undefined

			return (await readTimeline(transport, { source: props.source.id }, a, b)).sources[0]
		},
		[transport, hex(props.source.id)],
	)

	// The engine follows the timeline and the relay as they change.
	useEffect(() => {
		if (tl.data !== undefined) engine.current?.learn(strip, tl.data.from, tl.data.to)
	}, [tl.data])
	useEffect(() => {
		engine.current?.setRecent(props.live)
	}, [props.live?.recentUrl, props.live?.viewToken])
	useEffect(
		() => () => {
			engine.current?.destroy()
			engine.current = null
			started.current = false
		},
		[],
	)

	// Live: WHEP on the same element, the engine gone; back to playback on
	// the next pick.
	useEffect(() => {
		if (mode !== 'live' || video.current === null || props.live === undefined) return
		engine.current?.destroy()
		engine.current = null
		setHead(undefined)
	}, [mode, props.live?.whepUrl])
	// After the recording's engine lets go of the element.
	useWhep(video, props.live?.whepUrl, props.live?.viewToken, setStatus, mode === 'live' && props.live !== undefined, { refresh: props.refresh })

	/** Whether the axis goes along with the playhead: until somebody moves it away. */
	const along = useRef(true)
	const seek = (wall: number): void => {
		const el = video.current
		if (el === null || sandbox) return
		wall = Math.min(wall, Date.now())
		along.current = true
		setMode('playback')
		// Where the axis goes along to from now on, and not where it last was.
		setHead(wall)
		if (engine.current !== null && !engine.current.holds(wall)) {
			// The last one's source closed under it, or its media time does not
			// reach this far: a fresh one for this pick.
			engine.current.destroy()
			engine.current = null
		}
		if (engine.current === null) {
			engine.current = new Engine(el, wall, slotOf(props.source), {
				status: setStatus,
				head: setHead,
				live: () => setMode('live'),
				look,
				ended: () => setEnds(new Map(found)),
				renew: props.refresh,
			})
			if (tl.data !== undefined) engine.current.learn(strip, tl.data.from, tl.data.to)
			engine.current.setRecent(props.live)
		}
		void engine.current.seek(wall)
	}
	const goLive = (): void => {
		setMode('live')
		setEnd(undefined)
	}
	/** show moves the axis to end at a moment, or to follow the clock when that is about now. */
	const show = (at: number, s = span): void => {
		const n = Date.now()
		setNow(n)
		setSpan(s)
		setEnd(at >= n - s * NEAR ? undefined : Math.max(at, s))
	}
	const pan = (by: number): void => {
		along.current = false
		show(to + by * span)
	}
	const zoom = (s: number): void => {
		// About the playhead where it is on the axis, else about its middle.
		const about = head !== undefined && head >= from && head <= to ? head : end === undefined ? to : (from + to) / 2
		show(about + ((to - about) / span) * s, s)
	}
	/** jump goes to a moment somebody typed: the axis around it, and it plays. */
	const jump = (wall: number): void => {
		show(wall + span / 2)
		seek(wall)
	}

	// The axis goes along when the playhead runs off it.
	useEffect(() => {
		if (!along.current || head === undefined || mode !== 'playback') return
		if (head > to || head < from) show(head + span * 0.75)
	}, [head, from, to])

	// The address says where the deck stands, so a reload, *back* from another
	// page and a link sent to somebody come to the same place. It is replaced
	// and not added to: *back* leaves the page, and does not walk its clicks.
	const written = useRef(props.query)
	const place: Place = { at: mode === 'live' ? 'live' : head === undefined ? undefined : Math.floor(head / (5 * SECOND)) * 5 * SECOND, span, to: end }
	const query = queryOf(place)
	useEffect(() => {
		// Not before the place the address came with was gone to.
		if (!started.current || query === written.current) return
		written.current = query
		history.replaceState(history.state, '', `${props.at}?${query}`)
	}, [query, props.at])

	// The place an address names: at first, and when it is changed by hand.
	const go = (p: Place): void => {
		setSpan(p.span)
		setEnd(p.to)
		if (p.at === 'live') setMode('live')
		else if (p.at !== undefined) seek(p.at)
	}
	useEffect(() => {
		if (started.current && props.query === written.current) return
		written.current = props.query
		started.current = true
		go(placeOf(props.query, Date.now()))
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [props.query])

	const toggle = (): void => {
		const el = video.current
		if (el === null) return
		if (el.paused) void el.play().catch(() => {})
		else el.pause()
	}
	const doExport = async (a: number, b: number): Promise<void> => {
		setExporting('preparing')
		setExported(undefined)
		setRefused(undefined)
		try {
			await exportFile(a, b)
		} catch (err) {
			if (err instanceof Apart && err.parts.length > 0) setParts(err.parts)
			else setRefused(`the export failed: ${(err instanceof ConnectError ? err.rawMessage : err instanceof Error ? err.message : String(err)).slice(0, 300)}`)
		} finally {
			setExporting(undefined)
		}
	}
	const exportFile = async (a: number, b: number): Promise<void> => {
		let url: string | undefined
		try {
			// The Control Plane streams the file as an ordinary download, which
			// starts at once and holds none of it in the page (mp4-export.md).
			url = (await exportLink.call({ source: byId(props.source.id), dateFrom: timestampFromMs(a), dateTo: timestampFromMs(b) })).url
		} catch (err) {
			// Where exports are not enabled the page joins the file itself.
			if (!(err instanceof ConnectError && err.code === Code.FailedPrecondition)) throw err
		}
		if (url !== undefined) {
			await admit(url)
			const link = document.createElement('a')
			link.href = url
			link.rel = 'noreferrer'
			link.click()
			setExported({ text: "downloading: see the browser's downloads" })
			return
		}
		setExporting('fetching')
		const began = performance.now()
		// Read for the range itself: the marks may lie outside what the axis
		// shows by now, and a token may have ended since it was drawn.
		const laminae = (await look(a, b))?.laminae ?? []
		const { bytes, timing } = await exportRange(laminae, a, b, slotOf(props.source), (n) => setExporting(`fetching, ${Math.round(n / 1e6)} MB`))
		const name = `${props.source.alias}-${new Date(a).toISOString().replace(/[:.]/g, '-')}-${Math.round((b - a) / 1000)}s.mp4`
		const joined = performance.now()
		const blob = URL.createObjectURL(new Blob([bytes], { type: 'video/mp4' }))
		timing.assemble_ms += performance.now() - joined
		timing.total_ms = performance.now() - began
		setExported({ text: `saved ${name}, ${(bytes.length / 1e6).toFixed(1)} MB`, detail: describe(timing) })
		report(timing)
		const link = document.createElement('a')
		link.href = blob
		link.download = name
		link.click()
		setTimeout(() => URL.revokeObjectURL(blob), 60_000)
	}
	const exportMarked = (): void => {
		if (mark.a === undefined || mark.b === undefined) return
		setParts([])
		// The playhead falls between milliseconds, which a Timestamp is not made of.
		void doExport(Math.floor(Math.min(mark.a, mark.b)), Math.ceil(Math.max(mark.a, mark.b)))
	}
	const sync = (): void => setPaused(video.current?.paused ?? true)
	const zoomed = SPANS.findIndex((s) => s.ms === span)

	return (
		<div className="deck">
			<div className="player">
				<video
					ref={video}
					playsInline
					muted
					controls
					onPlay={sync}
					onPause={sync}
					// A source taken away or put there pauses the element and says nothing else.
					onEmptied={sync}
					onLoadStart={sync}
					onTimeUpdate={() => engine.current?.tick()}
					onWaiting={() => engine.current?.waiting()}
					onSeeking={() => engine.current?.seeking()}
				/>
				<div className="under">
					<b>
						{props.source.alias}
						<span className="dim"> #{props.source.ordinal}</span>
					</b>
					<Badge tone={status.tone}>{status.text}</Badge>
					<span className="mono when">{head === undefined || mode === 'live' ? (mode === 'live' ? 'live' : '--:--:--') : clock(head)}</span>
				</div>
			</div>
			<div className="controls">
				<button onClick={() => seek((head ?? Date.now()) - 10_000)} disabled={sandbox} title="ten seconds back">
					⟲ 10 s
				</button>
				<button onClick={toggle} disabled={mode === 'idle'} title={paused ? 'play' : 'pause'} aria-label={paused ? 'play' : 'pause'}>
					{paused ? '▶' : '❚❚'}
				</button>
				<button onClick={() => seek((head ?? Date.now()) + 10_000)} disabled={sandbox || head === undefined || mode === 'live'} title="ten seconds on">
					10 s ⟳
				</button>
				<button
					onClick={() => {
						show(Date.now())
						seek(Date.now() - 10_000)
					}}
					disabled={sandbox}
					title="what the relay still holds: the last ten seconds"
				>
					10 s ago
				</button>
				<button onClick={goLive} disabled={sandbox || props.live === undefined || mode === 'live'} className={mode === 'live' ? 'primary' : ''} title="live, through the relay">
					● Live
				</button>
				<span className="grow" />
				<GoTo at={head ?? to} go={jump} disabled={false} />
			</div>
			<Axis strip={strip} ends={ends} read={tl.data} loading={tl.loading} from={from} to={to} head={mode === 'live' ? undefined : head} mark={mark} onPick={seek} />
			<div className="controls axis-controls">
				<button onClick={() => pan(-0.5)} title="show what came before">
					◀ earlier
				</button>
				<button onClick={() => pan(0.5)} disabled={end === undefined} title="show what came after">
					later ▶
				</button>
				<button onClick={() => {
						along.current = false
						show(Date.now())
					}} disabled={end === undefined} title="show the time up to now">
					now
				</button>
				<span className="grow" />
				<span className="zoom">
					<button onClick={() => zoom(SPANS[zoomed + 1]!.ms)} disabled={zoomed >= SPANS.length - 1} title="show more time" aria-label="zoom out">
						−
					</button>
					<select value={span} onChange={(e) => zoom(Number(e.target.value))} aria-label="span">
						{SPANS.map((s) => (
							<option key={s.ms} value={s.ms}>
								{s.label}
							</option>
						))}
					</select>
					<button onClick={() => zoom(SPANS[zoomed - 1]!.ms)} disabled={zoomed <= 0} title="show less time, closer" aria-label="zoom in">
						+
					</button>
				</span>
			</div>
			<div className="controls">
				<button onClick={() => setMark({ ...mark, a: head })} disabled={head === undefined} title="the export starts at the playhead">
					mark start
				</button>
				<button onClick={() => setMark({ ...mark, b: head })} disabled={head === undefined} title="the export ends at the playhead">
					mark end
				</button>
				<span className="mono dim">
					{mark.a !== undefined ? clock(mark.a) : '…'} – {mark.b !== undefined ? clock(mark.b) : '…'}
				</span>
				<button className="primary" onClick={exportMarked} disabled={mark.a === undefined || mark.b === undefined || exporting !== undefined || sandbox}>
					{exporting ?? 'download MP4'}
				</button>
			</div>
			{parts.length > 0 && <Parts parts={parts} busy={exporting !== undefined} onPick={(p) => void doExport(p.from, p.to)} />}
			{exported !== undefined && (
				<p className="dim exported" title={exported.detail}>
					{exported.text}
				</p>
			)}
			{refused !== undefined && <p className="bad">{refused}</p>}
			{tl.data?.cut === true && <p className="warn">There are more segments here than the axis lists; zoom in to see them all.</p>}
			{tl.data === undefined && tl.error !== undefined ? <Err error={tl.error} /> : <Stale of={[{ asOf: tl.asOf, failing: tl.error, data: tl.data }]} />}
			{sandbox && <p className="dim">The sandbox has no bytes to play: the axis is real, the video is not.</p>}
		</div>
	)
}

/** GoTo is a day and a time to go to, on the browser's clock, with its zone beside it. */
function GoTo(props: { at: number; go: (wall: number) => void; disabled: boolean }): ReactNode {
	const [typed, setTyped] = useState<string | undefined>(undefined)
	const value = typed ?? local(props.at)
	// A time with no zone is read as the browser's own, its summer time included.
	const wall = new Date(value).getTime()
	const ok = Number.isFinite(wall) && wall > 0
	const future = ok && wall > Date.now()

	return (
		<form
			className="go-to"
			onSubmit={(e) => {
				e.preventDefault()
				if (!ok || future) return
				setTyped(undefined)
				props.go(wall)
			}}
		>
			<input type="datetime-local" step={1} value={value} max={local(Date.now())} onChange={(e) => setTyped(e.target.value)} aria-label="date and time" />
			<span className="dim zone">{ok ? zone(wall) : ''}</span>
			<button type="submit" disabled={!ok || future || props.disabled} title={future ? 'that is yet to come' : 'show and play that moment'}>
				go
			</button>
		</form>
	)
}

/** Parts offers a range across a change of the encoder as the files it does download as. */
function Parts(props: { parts: Part[]; busy: boolean; onPick: (p: Part) => void }): ReactNode {
	const time = clock
	const last = props.parts.length - 1
	const label = (p: Part, i: number): string => {
		if (last === 0) return `${time(p.from)} – ${time(p.to)}`
		if (i === 0) return `up to ${time(p.to)}`
		return i === last ? `from ${time(p.from)}` : `${time(p.from)} – ${time(p.to)}`
	}

	return (
		<div className="controls parts">
			<span>The camera's video settings changed in this range. Download each side as its own file:</span>
			{props.parts.map((p, i) => (
				<button key={p.from} onClick={() => props.onPick(p)} disabled={props.busy}>
					{label(p, i)}
				</button>
			))}
		</div>
	)
}

/** STEPS are how far apart the axis writes a time; from an hour up they fall on the hours of the day here. */
const STEPS = [MINUTE, 2 * MINUTE, 5 * MINUTE, 10 * MINUTE, 15 * MINUTE, 30 * MINUTE, HOUR, 2 * HOUR, 3 * HOUR, 6 * HOUR, 12 * HOUR, DAY]

/**
 * ticksOf is where the axis writes a time, at most `most` of them: on round
 * times of the browser's own day, counted from its midnight -- which is not
 * a multiple of anything since 1970 where the zone is not a whole hour, or
 * where a day has twenty-three. The first of each day says its date.
 */
export function ticksOf(from: number, to: number, most: number): Array<{ at: number; day: boolean }> {
	const step = STEPS.find((s) => (to - from) / s <= most) ?? DAY
	const out: Array<{ at: number; day: boolean }> = []
	const d = new Date(from)
	let last = ''
	for (let day = new Date(d.getFullYear(), d.getMonth(), d.getDate()); day.getTime() <= to; day = new Date(day.getFullYear(), day.getMonth(), day.getDate() + 1)) {
		for (let m = 0; m < DAY / MINUTE; m += step / MINUTE) {
			// By the clock and not by adding: an hour the clocks skip is not there.
			const t = new Date(day.getFullYear(), day.getMonth(), day.getDate(), 0, m)
			if (t.getHours() * 60 + t.getMinutes() !== m) continue
			const at = t.getTime()
			if (at < from || at > to) continue
			const name = t.toDateString()
			out.push({ at, day: name !== last })
			last = name
		}
	}

	return out
}

/** useWide says how wide an element is, for how much fits in it. */
function useWide<T extends Element>(): [React.RefObject<T | null>, number] {
	const ref = useRef<T>(null)
	const [wide, setWide] = useState(960)
	useEffect(() => {
		const el = ref.current
		if (el === null) return
		const o = new ResizeObserver(() => setWide(el.clientWidth))
		o.observe(el)

		return () => o.disconnect()
	}, [])

	return [ref, wide]
}

/** Axis is the time axis: what is stored and what is missing, the playhead, the export marks. */
function Axis(props: {
	strip: TimelineSource | undefined
	/** Where recordings cut short were found to end, by `keyOf`. */
	ends: ReadonlyMap<string, number>
	/** What of the time was read: the rest is on its way, and is drawn as that. */
	read: { from: number; to: number } | undefined
	loading: boolean
	from: number
	to: number
	head: number | undefined
	mark: { a: number | undefined; b: number | undefined }
	onPick: (wall: number) => void
}): ReactNode {
	const w = 1000
	const h = 36
	const { from, to } = props
	const span = to - from
	const [ref, wide] = useWide<HTMLDivElement>()
	const x = (ms: number): number => Math.max(0, Math.min(w, ((ms - from) / span) * w))
	// What the timeline says does not move with the playhead, which does many times a second.
	const drawn = useMemo(() => {
		const rects: ReactNode[] = []
		for (const g of props.strip?.gaps ?? []) {
			const a = date(g.dateFrom)?.getTime()
			const b = date(g.dateTo)?.getTime()
			if (a === undefined || b === undefined || b <= from || a >= to) continue
			rects.push(
				<rect key={`g${a}`} className={gapClass(g.reason)} x={x(a)} y={6} width={Math.max(1, x(b) - x(a))} height={h - 12}>
					<title>{gapTitle(g)}</title>
				</rect>,
			)
		}
		for (const r of runs(props.strip?.laminae ?? [], from, to, w, (l) => props.ends.get(keyOf(l)))) {
			// One cut short is half as high, so that it is not told by its color alone.
			const y = r.incomplete ? h / 2 : 8
			rects.push(
				<rect key={`l${r.a}`} className={runClass(r)} x={x(r.a)} y={y} width={Math.max(r.incomplete ? 2 : 1, x(r.b) - x(r.a) - 0.5)} height={h - 8 - y} rx={1}>
					<title>{runTitle(r)}</title>
				</rect>,
			)
		}

		return rects
	}, [props.strip, props.ends, from, to])
	const cut = (props.strip?.laminae ?? []).some((l) => l.incomplete && (date(l.dateStarted)?.getTime() ?? to) < to && (props.ends.get(keyOf(l)) ?? date(l.dateEnded)?.getTime() ?? 0) > from)
	const unread: Array<[number, number]> = props.read === undefined ? [[from, to]] : [[from, Math.min(to, props.read.from)], [Math.max(from, props.read.to), to]]
	const pick = (e: React.MouseEvent<SVGSVGElement>): void => {
		const r = e.currentTarget.getBoundingClientRect()
		const wall = from + ((e.clientX - r.left) / r.width) * span
		props.onPick(Math.round(wall))
	}
	const ticks = ticksOf(from, to, Math.max(2, Math.floor(wide / 110)))
	const edge = (ms: number): string => new Date(ms).toLocaleDateString(undefined, { weekday: 'short', year: 'numeric', month: 'short', day: 'numeric' })
	const time = (ms: number): string => new Date(ms).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' })

	return (
		<div className="axis" ref={ref}>
			<div className="days dim">
				<span>{edge(from) === edge(to) ? edge(from) : `${edge(from)} – ${edge(to)}`}</span>
				<span className="zone">
					{time(from)} – {time(to)} {zone(to)}
				</span>
			</div>
			<svg className="strip" viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none" onClick={pick} role="slider" aria-label="time" aria-valuetext={props.head === undefined ? 'no moment picked' : clock(props.head)}>
				<rect className="axis-bg" x={0} y={6} width={w} height={h - 12} />
				{drawn}
				{props.loading &&
					unread.filter(([a, b]) => x(b) - x(a) > 3).map(([a, b]) => <rect key={a} className="unread" x={x(a)} y={6} width={x(b) - x(a)} height={h - 12} />)}
				{props.mark.a !== undefined && props.mark.b !== undefined && (
					<rect className="mark" x={x(Math.min(props.mark.a, props.mark.b))} y={2} width={Math.max(2, Math.abs(x(props.mark.a) - x(props.mark.b)))} height={h - 4} />
				)}
				{props.head !== undefined && props.head >= from && props.head <= to && <line className="head" x1={x(props.head)} x2={x(props.head)} y1={0} y2={h} />}
			</svg>
			<div className="ticks">
				{ticks.map((t) => (
					<span key={t.at} style={{ left: `${(((t.at - from) / span) * 100).toFixed(2)}%` }} className={`${t.day ? 'day' : ''} ${((to - t.at) / span) * wide < 70 ? 'last' : ''}`}>
						{time(t.at)}
						{t.day && <small>{new Date(t.at).toLocaleDateString(undefined, { month: 'short', day: 'numeric' })}</small>}
					</span>
				))}
			</div>
			{cut && (
				<div className="legend">
					<span>
						<i className="cut" /> cut short: its producer stopped before the end; it plays up to there
					</span>
				</div>
			)}
		</div>
	)
}

// ---- the engine -----------------------------------------------------------

/** Lamina is a stored one as the engine keeps it, with times in ms. */
interface Lamina {
	id: string
	/** What its bytes are known by (`keyOf`). */
	key: string
	start: number
	/** For one cut short, the timeline's estimate until its bytes were looked at. */
	end: number
	/** Where the timeline says it ends. */
	told: number
	size: number
	url: string
	available: boolean
	/** Cut short with its producer: no index, and no `date_ended` of its own. */
	cut: boolean
}

/**
 * keyOf names a lamina's bytes: those of one cut short are replaced when its
 * producer comes back with the whole segment, and the lamina is the same.
 */
function keyOf(l: TimelineLamina): string {
	return `${hex(l.laminaId)}/${l.size}`
}

/**
 * found is where laminae cut short end, in wall-clock ms by `keyOf`, for
 * those whose bytes were looked at; where it began, for one that has nothing
 * to play.
 */
const found = new Map<string, number>()

/** Meta is what a lamina's bytes say about themselves, fetched once. */
interface Meta {
	init: Init
	keys: Key[]
	/** Where the fragments end: the index begins there, if there is one. */
	dataEnd: number
	/** Of a lamina without an index: where it was cut, and its keyframes one at a time. */
	cut?: Cut
}

/** Spent sums what requests took: sent to the response's head, then its body. */
interface Spent {
	requests: number
	firstByte: number
	body: number
}

/**
 * A node answers 503 when it is at its read session limit, shared by every
 * reader of it. A wait and another try is what it asks for; a page cannot
 * read its Retry-After across origins, so the waits are the page's own.
 */
const busyWaits = [1000, 2000, 4000]

async function fetchRange(url: string, from: number, to: number): Promise<Response> {
	for (let i = 0; ; i++) {
		const r = await fetch(url, { headers: { Range: `bytes=${from}-${to}` } })
		if (r.status !== 503 || i >= busyWaits.length) return r
		await r.body?.cancel()
		await new Promise((done) => setTimeout(done, busyWaits[i]))
	}
}

/** mapLimit is Promise.all over items, with at most limit of them at once. */
async function mapLimit<T, U>(items: T[], limit: number, f: (item: T) => Promise<U>): Promise<U[]> {
	const out = new Array<U>(items.length)
	let next = 0
	const worker = async (): Promise<void> => {
		while (next < items.length) {
			const i = next++
			out[i] = await f(items[i]!)
		}
	}
	await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker))
	return out
}

/**
 * range fetches a byte range, by the token the URL carries. With progress,
 * the body is read as it arrives and progress hears each piece's length.
 */
async function range(url: string, from: number, to: number, spent?: Spent, progress?: (bytes: number) => void): Promise<Bytes> {
	const sent = performance.now()
	const r = await fetchRange(url, from, to)
	const head = performance.now()
	if (r.status !== 206 && r.status !== 200) throw new Error(`${r.status} from the node`)
	let b: Bytes
	if (progress !== undefined && r.status === 206 && r.body !== null) {
		b = new Uint8Array(to - from + 1)
		let n = 0
		const reader = r.body.getReader()
		for (;;) {
			const { done, value } = await reader.read()
			if (done) break
			if (n + value.length > b.length) throw new Error('the node sent more than the range')
			b.set(value, n)
			n += value.length
			progress(value.length)
		}
		if (n !== b.length) throw new Error('the node sent less than the range')
	} else {
		b = new Uint8Array(await r.arrayBuffer())
		progress?.(Math.min(b.length, to - from + 1))
	}
	if (spent !== undefined) {
		spent.requests++
		spent.firstByte += head - sent
		spent.body += performance.now() - head
	}

	return r.status === 200 ? b.slice(from, to + 1) : b
}

const metas = new Map<string, Promise<Meta | undefined>>()

/**
 * metaOf reads a lamina's index and init segment, once per lamina; undefined
 * is one cut short before it had anything that plays.
 */
function metaOf(l: Lamina): Promise<Meta | undefined> {
	let p = metas.get(l.key)
	if (p === undefined) {
		p = (async () => {
			const n = l.cut ? 0 : indexSize(await range(l.url, Math.max(0, l.size - 16), l.size - 1))
			if (n > 0) {
				const idx = parseIndex(await range(l.url, l.size - n, l.size - 1))
				if (idx !== undefined && idx.keys.length > 0) {
					const first = idx.keys[0]!
					const init = parseInit(await range(l.url, 0, first.offset - 1))
					if (init === undefined) throw new Error('no init segment')

					return { init, keys: idx.keys, dataEnd: l.size - n }
				}
			}
			// No index, as a lamina cut short has none: what its fragments say.
			const cut = await openCut((from, to) => range(l.url, from, to - 1), l.size)
			if (cut === undefined && !l.cut) throw new Error('not a lamina this plays')

			return cut === undefined ? undefined : { init: cut.init, keys: cut.keys, dataEnd: cut.dataEnd, cut }
		})()
		metas.set(l.key, p)
		p.catch(() => metas.delete(l.key))
	}

	return p
}

/** ahead is how far past the playhead the engine keeps bytes, in seconds. */
const ahead = 20
/**
 * chunk is one Range fetch of a lamina while it plays: a megabyte ahead of
 * the playhead at a time. An export asks for each lamina's range at once.
 */
const chunk = 1 << 20

/** Job is bytes on their way into the SourceBuffer. */
interface Job {
	bytes: Bytes
	place: Placed | undefined
	done: () => void
	fail: (e: unknown) => void
}

interface Hooks {
	status: (s: Status) => void
	head: (wall: number | undefined) => void
	live: () => void
	/** look reads the camera's timeline for a range the engine does not know. */
	look: (from: number, to: number) => Promise<TimelineSource | undefined>
	/** ended hears that the end of a recording cut short was found. */
	ended: () => void
	/** renew asks for a fresh token when the relay refused the one there is. */
	renew: () => void
}

/** Placed is where an init segment's media goes: the offset, its codecs, and whether the buffer is emptied for it. */
interface Placed {
	offset: number
	codecs: string
	fresh?: boolean
}

/**
 * How short of the end of what is buffered an element may stop, in seconds:
 * Chromium was seen to run out of data 80 to 270 ms early, the more the
 * busier the machine.
 */
const SHORT = 0.5
/** How long it stands there, in ms, before that is taken for the end and not for a slow decoder. */
const STILL = 500
/** How far on the engine looks at once, past what the axis holds. */
const LOOK = HOUR
/** How far on it looks for the next recording, after a gap. */
const NEXT = 24 * HOUR
/** The relay's window is minutes long; nothing older than this is asked of it. */
const RECENT = 20 * MINUTE

/** playing is what the page says while a lamina plays. */
function playing(l: Lamina): Status {
	return { tone: 'ok', text: l.cut ? `playing a recording cut short at ${clock(l.end)}` : 'playing the recording' }
}

/**
 * Engine drives one MediaSource: a moment becomes a lamina and a keyframe,
 * the bytes stream in ahead of the playhead, the next lamina follows, and
 * the relay's recent window takes over where the store ends.
 */
class Engine {
	private readonly ms = new MediaSource()
	private sb: SourceBuffer | undefined
	private readonly url: string
	/** base is the wall time of media time zero: a day before the engine was made, or half of one before an older moment. */
	private readonly base: number
	private readonly ends: number = Date.now() + HOUR
	private laminae: Lamina[] = []
	/** open is where a segment is still being stored: nobody can read it yet. */
	private open: Array<{ start: number; end: number }> = []
	/** known is what of the camera's time the laminae are all of. */
	private known: { from: number; to: number } | undefined
	private recent: { url: string; token: string } | undefined
	private gen = 0
	/** codecs is what the SourceBuffer was last made or changed for. */
	private codecs = ''
	private queue: Job[] = []
	/** adding is the job the SourceBuffer is at. */
	private adding: Job | undefined
	private stream: { lamina: Lamina; meta: Meta; next: number } | { recentEnd: number } | undefined
	/** pumping is the pick a pump is at work for. */
	private pumping: number | undefined
	/** still is the media time the element was found standing at, out of frames. */
	private still: number | undefined
	private closed = false
	/** target is the media time the engine itself last set, so its own seek is not taken for the viewer's. */
	private target: number | undefined
	private loading = false

	constructor(private readonly video: HTMLVideoElement, wall: number, /** How long a segment may be, in ms. */ private readonly slot: number, private readonly hooks: Hooks) {
		this.base = Math.min(Date.now() - 24 * HOUR, wall - 12 * HOUR)
		this.url = URL.createObjectURL(this.ms)
		this.ms.addEventListener('sourceopen', () => {
			if (this.sb !== undefined) return
			this.ms.duration = (this.ends - this.base) / 1000
			// The SourceBuffer waits for the first init segment: the tracks a
			// capture writes differ (video alone, or AAC or Opus beside it),
			// and a browser refuses a segment that lacks a promised one.
			this.next()
		})
		this.ms.addEventListener('sourceclose', () => {
			// The element let go of the source, an error most likely: its
			// SourceBuffer is gone, and nothing more can be played through it.
			if (this.closed) return
			this.closed = true
			this.gen++
			this.drop()
			this.hooks.status({ tone: 'bad', text: `the player stopped${video.error === null ? '' : `: ${video.error.message}`}`.slice(0, 120) })
		})
		if (video.srcObject !== null) video.srcObject = null
		video.src = this.url
	}

	/** learn is the camera's timeline of a range as just read: it replaces what was known of that range, and joins what is known beside it. */
	learn(of: TimelineSource | undefined, from: number, to: number): void {
		const k = this.known
		const beside = k !== undefined && k.from <= to && from <= k.to
		const fresh = (of?.laminae ?? [])
			.map((l) => ({
				id: hex(l.laminaId),
				key: keyOf(l),
				start: date(l.dateStarted)?.getTime() ?? 0,
				end: (l.incomplete ? found.get(keyOf(l)) : undefined) ?? date(l.dateEnded)?.getTime() ?? 0,
				told: date(l.dateEnded)?.getTime() ?? 0,
				size: Number(l.size),
				url: l.url,
				available: l.state === ReadState.AVAILABLE,
				cut: l.incomplete,
			}))
			.filter((l) => l.start > 0 && l.end > l.start && l.url !== '')
		const ids = new Set(fresh.map((l) => l.id))
		const kept = beside ? this.laminae.filter((l) => !ids.has(l.id) && (l.end <= from || l.start >= to)) : []
		this.laminae = [...kept, ...fresh].sort((a, b) => a.start - b.start)
		const open = (of?.gaps ?? [])
			.filter((g) => g.reason === GapReason.IN_PROGRESS)
			.map((g) => ({ start: date(g.dateFrom)?.getTime() ?? 0, end: date(g.dateTo)?.getTime() ?? 0 }))
		this.open = [...(beside ? this.open.filter((o) => o.end <= from || o.start >= to) : []), ...open]
		this.known = beside ? { from: Math.min(k.from, from), to: Math.max(k.to, to) } : { from, to }
	}

	/** opens says whether a segment is still being stored in some of a time, and is not a lamina yet. */
	private opens(from: number, to: number): boolean {
		return this.open.some((o) => o.start < to && o.end > from)
	}

	/**
	 * reach is how far a lamina cut short can have gone on: past the estimate
	 * of its end to that of its segment, but not into the next one.
	 */
	private reach(l: Lamina): number {
		const next = this.laminae.find((x) => x.start > l.start)

		return Math.min(Math.max(l.told, l.end, l.start + this.slot), next?.start ?? Infinity)
	}

	/** covering is the lamina a moment is in, or may be, for one cut short whose bytes have not said where it ends. */
	private covering(wall: number): Lamina | undefined {
		return this.laminae.find((l) => l.available && l.start <= wall && wall < (l.cut ? Math.min(found.get(l.key) ?? Infinity, this.reach(l)) : l.end))
	}

	/**
	 * opened is a lamina's meta, once its end is known from it: the timeline
	 * only estimates that of one cut short. Undefined is one with nothing
	 * that plays, which is not looked at again.
	 */
	private async opened(l: Lamina): Promise<Meta | undefined> {
		const meta = await metaOf(l)
		if (!l.cut) return meta
		const end = l.start + (meta?.cut?.seconds ?? 0) * 1000
		for (const x of [l, ...this.laminae]) if (x.key === l.key) x.end = end
		if (meta === undefined) this.laminae = this.laminae.filter((x) => x.key !== l.key)
		if (found.get(l.key) !== end) {
			found.set(l.key, end)
			this.hooks.ended()
		}

		return meta
	}

	/** knows says whether what is stored about a moment is known, as far as it can be: the last minute is still being written. */
	private knows(wall: number): boolean {
		return this.known !== undefined && this.known.from <= wall && (wall < this.known.to || this.known.to > Date.now() - MINUTE)
	}

	/** learnAt looks for what is stored about a moment, if it is not known. */
	private async learnAt(wall: number): Promise<void> {
		if (this.knows(wall)) return
		const from = wall - MINUTE
		const to = Math.min(Date.now(), wall + LOOK)
		this.learn(await this.hooks.look(from, Math.max(to, from + MINUTE)), from, Math.max(to, from + MINUTE))
	}

	/** nextAfter is the next recording that begins after a moment, looked for up to a day on. */
	private async nextAfter(wall: number): Promise<Lamina | undefined> {
		const known = (): Lamina | undefined => this.laminae.find((l) => l.available && l.start > wall)
		const next = known()
		if (next !== undefined || this.known === undefined) return next
		const from = Math.max(wall, this.known.to)
		const to = Math.min(Date.now(), wall + NEXT)
		if (to - from < MINUTE) return undefined
		this.learn(await this.hooks.look(from, to), from, to)

		return known()
	}

	setRecent(live: LiveSource | undefined): void {
		this.recent = live === undefined || live.recentUrl === '' ? undefined : { url: live.recentUrl, token: live.viewToken }
	}

	/** holds says whether the engine can play a moment: not once its source closed, nor before its media time begins or past its end. */
	holds(wall: number): boolean {
		return !this.closed && wall >= this.base && wall <= this.ends
	}

	destroy(): void {
		this.closed = true
		this.gen++
		this.drop()
		try {
			if (this.ms.readyState === 'open') this.ms.endOfStream()
		} catch {
			// Closed already.
		}
		URL.revokeObjectURL(this.url)
		if (this.video.src === this.url) this.video.removeAttribute('src')
	}

	/** wall is a media time as wall-clock ms, and media the other way. */
	private wall(t: number): number {
		return this.base + t * 1000
	}
	private media(wall: number): number {
		return (wall - this.base) / 1000
	}

	/** seek plays from a moment: what is buffered, a lamina, or the recent window. */
	async seek(wall: number): Promise<void> {
		if (this.closed) return
		const gen = ++this.gen
		const t = this.media(wall)
		this.hooks.head(wall)
		// Not without its stream, which a pick that found nothing let go of: it would end with what is buffered.
		if (this.stream !== undefined && this.buffered(t)) {
			const l = this.covering(wall)
			if (l !== undefined && 'lamina' in this.stream) this.hooks.status(playing(l))
			this.setTime(t)
			void this.video.play().catch(() => {})
			return
		}
		this.stream = undefined
		this.drop()
		if (this.sb !== undefined && this.sb.updating) this.sb.abort()
		this.loading = true
		try {
			let lamina = this.covering(wall)
			if (lamina === undefined && !this.knows(wall)) {
				// Off the axis, or on one that is still being read.
				this.hooks.status({ tone: 'dim', text: `looking at ${clock(wall)}` })
				try {
					await this.learnAt(wall)
				} catch (err) {
					if (gen === this.gen) this.hooks.status({ tone: 'bad', text: `what is stored could not be read: ${String(err)}`.slice(0, 120) })
					return
				}
				if (gen !== this.gen) return
				lamina = this.covering(wall)
			}
			while (lamina !== undefined) {
				if (lamina.cut) {
					// Only its bytes say whether it goes on as far as this.
					this.hooks.status({ tone: 'dim', text: 'looking for where the recording was cut short' })
					try {
						await this.opened(lamina)
					} catch (err) {
						if (gen === this.gen) this.hooks.status({ tone: 'bad', text: String(err).slice(0, 80) })
						return
					}
					if (gen !== this.gen) return
				}
				if (wall < lamina.end) {
					await this.playLamina(lamina, wall, gen)
					return
				}
				lamina = this.covering(wall)
			}
			const short = this.cutBefore(wall)
			const why = short !== undefined ? `cut short at ${clock(short)}` : this.opens(wall, wall + 1) ? `${clock(wall)} is still being stored, not yet available` : `nothing at ${clock(wall)}`
			const recent = wall > Date.now() - RECENT
			if (recent && (await this.playRecent(wall, gen)) === 'plays') return
			if (gen !== this.gen) return
			const next = await this.nextAfter(wall).catch(() => undefined)
			if (gen !== this.gen) return
			if (next !== undefined) {
				await this.playLamina(next, next.start, gen, `${why}; from the next recording`)
				return
			}
			// Nothing stored after it: what the relay holds, from where that begins.
			if (recent && (await this.playRecent(wall, gen, why)) === 'plays') return
			if (gen !== this.gen) return
			// What played before is another moment than the one picked.
			this.video.pause()
			this.hooks.status({ tone: 'warn', text: why.startsWith('nothing') ? `nothing recorded at ${clock(wall)}, nor in the day after it` : short !== undefined ? `${why}; nothing recorded after it` : why })
		} finally {
			if (gen === this.gen) this.loading = false
		}
	}

	/** cutBefore is where the recording before a moment was cut short, if its segment would have gone on to it. */
	private cutBefore(wall: number): number | undefined {
		const l = this.laminae.findLast((l) => l.available && l.start <= wall)

		return l !== undefined && l.cut && found.has(l.key) && wall < this.reach(l) ? l.end : undefined
	}

	/** setTime moves the playhead, and remembers it was the engine that did. */
	private setTime(t: number): void {
		this.target = t
		this.video.currentTime = t
	}

	/** seeking is the element's own seek bar: a moment picked there, not one the engine set. */
	seeking(): void {
		if (this.closed || !this.video.seeking || this.loading) return
		const t = this.video.currentTime
		if (this.target !== undefined && Math.abs(t - this.target) < 0.1) return
		if (this.stream !== undefined && this.buffered(t)) return
		void this.seek(this.wall(t))
	}

	/** tick keeps the bytes ahead of the playhead and the playhead reported. */
	tick(): void {
		if (this.closed) return
		const t = this.video.currentTime
		this.hooks.head(this.wall(t))
		if (this.stream !== undefined && 'recentEnd' in this.stream && this.wall(t) >= this.stream.recentEnd - 1500) {
			// The relay's window is played out: live from here.
			this.hooks.status({ tone: 'ok', text: 'caught up: live' })
			this.hooks.live()
			return
		}
		this.hop()
		void this.pump(this.gen)
		this.evict(t)
	}

	/**
	 * waiting is the element out of frames where it stands. It says so once,
	 * and may stand short of the end of what is buffered: so it is looked at
	 * again, and one that has not moved is taken to be at that end.
	 */
	waiting(): void {
		if (this.closed) return
		const t = this.video.currentTime
		this.hop()
		void this.pump(this.gen)
		this.watch(t)
	}

	/** watch looks at the element again in a while, and one that still stands at `t` goes on after what is buffered. */
	private watch(t: number): void {
		setTimeout(() => {
			if (this.closed || this.video.paused || this.video.currentTime !== t || this.video.readyState >= HTMLMediaElement.HAVE_FUTURE_DATA) return
			this.still = t
			this.hop(SHORT)
			void this.pump(this.gen)
		}, STILL)
	}

	/** live is the SourceBuffer while it is still the source's: none once that closed. */
	private live(): SourceBuffer | undefined {
		return this.closed ? undefined : this.sb
	}

	private buffered(t: number): boolean {
		const sb = this.live()
		if (sb === undefined) return false
		for (let i = 0; i < sb.buffered.length; i++) {
			if (sb.buffered.start(i) - 0.3 <= t && t < sb.buffered.end(i) - 0.3) return true
		}

		return false
	}

	/**
	 * bufferedAhead is how many seconds are buffered past the playhead, over
	 * the holes between them: a camera whose capture dropped frames leaves
	 * some inside a lamina, and what lies past one is still to be played.
	 * Only what follows is ever there, since a pick empties the buffer.
	 */
	private bufferedAhead(): number {
		const sb = this.live()
		if (sb === undefined) return 0
		const t = this.video.currentTime
		let sum = 0
		for (let i = 0; i < sb.buffered.length; i++) sum += Math.max(0, sb.buffered.end(i) - Math.max(t, sb.buffered.start(i)))

		return sum
	}

	/** hop takes the playhead over a hole it has come to, within `short` seconds: the element waits there for bytes nobody has. */
	hop(short = 0.15): void {
		const sb = this.live()
		if (sb === undefined || this.loading || this.video.paused || this.video.seeking) return
		const t = this.video.currentTime
		for (let i = 0; i < sb.buffered.length; i++) {
			// Only the piece it stands in, and only for one that is there after it.
			const past = sb.buffered.start(i) <= t && i + 1 < sb.buffered.length ? short : 0.15
			if (sb.buffered.end(i) - t > past) {
				if (sb.buffered.start(i) - t > 0.05) this.setTime(sb.buffered.start(i) + 0.001)
				return
			}
		}
	}

	private evict(t: number): void {
		const sb = this.live()
		if (sb === undefined || sb.updating || sb.buffered.length === 0) return
		const start = sb.buffered.start(0)
		if (t - start > 180) sb.remove(start, t - 90)
	}

	private async playLamina(l: Lamina, wall: number, gen: number, note?: string): Promise<void> {
		this.hooks.status({ tone: 'dim', text: 'reading the index' })
		let meta: Meta | undefined
		let k: Key | undefined
		const rel = (wall - l.start) / 1000
		try {
			meta = await this.opened(l)
			if (gen !== this.gen) return
			k = await meta?.cut?.keyAt(rel)
		} catch (err) {
			if (gen === this.gen) this.hooks.status({ tone: 'bad', text: String(err).slice(0, 80) })
			return
		}
		if (gen !== this.gen) return
		if (meta === undefined) {
			// Cut short before a whole fragment of it: as if it were not there.
			await this.seek(wall)
			return
		}
		const first = meta.keys[0]!
		if (k === undefined) {
			k = first
			for (const x of meta.keys) {
				if ((x.time - first.time) / meta.init.timescale <= rel) k = x
			}
		}
		// The lamina's first key fragment came at date_started: that is where
		// its decode time sits on the wall clock.
		const offset = this.media(l.start) - first.time / meta.init.timescale
		await this.append(meta.init.bytes, { offset, codecs: meta.init.codecs, fresh: true })
		if (gen !== this.gen) return
		this.stream = { lamina: l, meta, next: k.offset }
		this.setTime(Math.max(this.media(wall), this.media(l.start) + (k.time - first.time) / meta.init.timescale))
		void this.video.play().catch(() => {})
		this.hooks.status(note === undefined ? playing(l) : { tone: 'warn', text: note })
		await this.pump(gen)
	}

	/**
	 * playRecent plays a moment from the relay's window, if the window covers
	 * it: one that begins later is another time than was asked for, and plays
	 * only for `later`, which says why. `gone` is a relay with nothing to give.
	 */
	private async playRecent(wall: number, gen: number, later?: string): Promise<'plays' | 'later' | 'gone'> {
		if (this.recent === undefined) return 'gone'
		this.hooks.status({ tone: 'dim', text: 'asking the relay' })
		// The window begins at the oldest keyframe within `since`, so enough
		// more is asked for that one before the moment is in it.
		const since = Math.max(1, Math.ceil((Date.now() - wall) / 1000) + 12)
		const stop = new AbortController()
		let r: Response
		try {
			r = await fetch(`${this.recent.url}?token=${encodeURIComponent(this.recent.token)}&since=${since}`, { signal: stop.signal })
		} catch {
			return 'gone'
		}
		if (gen !== this.gen) {
			stop.abort()
			return 'plays'
		}
		if (r.status !== 200) {
			if (r.status === 401 || r.status === 403) this.hooks.renew()
			return 'gone'
		}
		const start = Date.parse(r.headers.get('Shale-Recent-Start') ?? '')
		const seconds = Number(r.headers.get('Shale-Recent-Seconds') ?? '0')
		if (later === undefined && start > wall + 1500) {
			// Known from the head: the minutes of video behind it are not read.
			stop.abort()
			return 'later'
		}
		let b: Bytes
		try {
			b = new Uint8Array(await r.arrayBuffer())
		} catch {
			return gen === this.gen ? 'gone' : 'plays'
		}
		if (gen !== this.gen) return 'plays'
		const init = parseInit(b)
		const time = init === undefined ? undefined : fragmentTime(b, init.track, init.bytes.length)
		if (init === undefined || time === undefined || !Number.isFinite(start)) {
			this.hooks.status({ tone: 'bad', text: 'the relay answered something this cannot play' })
			return 'plays'
		}
		const offset = this.media(start) - time / init.timescale
		await this.append(b, { offset, codecs: init.codecs, fresh: true })
		if (gen !== this.gen) return 'plays'
		this.stream = { recentEnd: start + seconds * 1000 }
		this.setTime(Math.max(this.media(wall), this.media(start)))
		void this.video.play().catch(() => {})
		this.hooks.status(start > wall + 1500 ? { tone: 'warn', text: `${later ?? `nothing at ${clock(wall)}`}; from ${clock(start)}, what the relay holds` } : { tone: 'ok', text: `the relay's last ${Math.round(seconds)} s` })

		return 'plays'
	}

	/** pump fetches the next chunk of the lamina while less than `ahead` is buffered. */
	private async pump(gen: number): Promise<void> {
		if (this.pumping === gen) return
		this.pumping = gen
		try {
			while (gen === this.gen && this.stream !== undefined && 'lamina' in this.stream && this.bufferedAhead() < ahead) {
				const s = this.stream
				if (s.next >= s.meta.dataEnd) {
					// The lamina is done: the one that follows it, or the relay.
					const follows = (): Lamina | undefined => this.laminae.find((l) => l.available && (l.start >= s.lamina.end - 1000 || s.lamina.cut) && l.id !== s.lamina.id && l.start > s.lamina.start)
					let after = follows()
					if (after === undefined && !this.knows(s.lamina.end + 1000)) {
						// The axis ends here, and the recording may not.
						await this.learnAt(s.lamina.end + 1000)
						if (gen !== this.gen) return
						after = follows()
					}
					if (after !== undefined && after.start - s.lamina.end < 1000) {
						const meta = await this.opened(after)
						if (gen !== this.gen) return
						// Cut short with nothing in it: the one after that.
						if (meta === undefined) continue
						const first = meta.keys[0]!
						await this.append(meta.init.bytes, { offset: this.media(after.start) - first.time / meta.init.timescale, codecs: meta.init.codecs })
						if (gen !== this.gen) return
						this.stream = { lamina: after, meta, next: first.offset }
						continue
					}
					// What is buffered plays out before the page goes on: the end
					// of this lamina is up to `ahead` seconds off, and the element
					// may stand short of it for good.
					const left = this.bufferedAhead()
					if (left > SHORT || (left > 0.05 && this.video.currentTime !== this.still)) {
						if (left <= SHORT) this.watch(this.video.currentTime)
						return
					}
					this.stream = undefined
					const g = ++this.gen
					if (Date.now() - s.lamina.end < RECENT) {
						// The rest is the relay's: the open lamina.
						this.hooks.status({ tone: 'dim', text: 'the store ends here; asking the relay for the rest' })
						if ((await this.playRecent(s.lamina.end, g, after === undefined ? (s.lamina.cut ? `cut short at ${clock(s.lamina.end)}` : `nothing at ${clock(s.lamina.end)}`) : undefined)) === 'plays' || g !== this.gen) return
					}
					after ??= await this.nextAfter(s.lamina.end)
					if (g !== this.gen) return
					const cut = s.lamina.cut ? `cut short at ${clock(s.lamina.end)}` : undefined
					const open = this.opens(s.lamina.end, after?.start ?? Infinity)
					if (after !== undefined) {
						// Not waited for: it pumps for itself, once this one has ended.
						void this.playLamina(after, after.start, g, `${cut !== undefined ? `${cut}; ` : ''}${open ? 'the rest is still being stored, not yet available' : 'nothing recorded'} until ${clock(after.start)}; from there`)
					} else {
						this.hooks.status({ tone: 'warn', text: open ? `${cut !== undefined ? `${cut}; ` : ''}what follows is still being stored, not yet available` : cut !== undefined ? `the recording was ${cut}` : 'the recording ends here' })
					}
					return
				}
				const end = Math.min(s.meta.dataEnd, s.next + chunk)
				const bytes = await range(s.lamina.url, s.next, end - 1)
				if (gen !== this.gen) return
				s.next = end
				await this.append(bytes)
			}
		} catch (err) {
			if (gen === this.gen) this.hooks.status({ tone: 'bad', text: String(err).slice(0, 80) })
		} finally {
			if (this.pumping === gen) this.pumping = undefined
		}
	}

	/** drop forgets what waits to be appended, and those who wait for it go on. */
	private drop(): void {
		const all = this.adding === undefined ? this.queue : [this.adding, ...this.queue]
		this.queue = []
		this.adding = undefined
		for (const job of all) job.done()
	}

	/**
	 * append queues bytes for the SourceBuffer; an init segment comes placed:
	 * the timestamp offset to set first, and the codecs it holds. It is done
	 * once they are in what is buffered, which says how much is left to play.
	 */
	private append(bytes: Bytes, place?: Placed): Promise<void> {
		return new Promise((done, fail) => {
			this.queue.push({ bytes, place, done, fail })
			this.next()
		})
	}

	private next(): void {
		if (this.closed) return
		let sb = this.sb
		// Before the first init segment the source must be open to take a SourceBuffer.
		if (sb === undefined ? this.ms.readyState !== 'open' : sb.updating) return
		const job = this.queue.shift()
		if (job === undefined) return
		try {
			if (job.place?.fresh === true && sb !== undefined && sb.buffered.length > 0) {
				// What was played before another moment was picked goes first:
				// left there, it would count as what lies ahead of this one.
				job.place = { ...job.place, fresh: false }
				this.queue.unshift(job)
				if (this.ms.readyState === 'open') sb.abort()
				sb.remove(0, Infinity)
				return
			}
			if (job.place !== undefined) {
				const type = `video/mp4; codecs="${job.place.codecs}"`
				if (sb === undefined) {
					sb = this.ms.addSourceBuffer(type)
					sb.mode = 'segments'
					sb.addEventListener('updateend', () => {
						this.adding?.done()
						this.adding = undefined
						this.next()
					})
					sb.addEventListener('error', () => this.hooks.status({ tone: 'bad', text: 'the browser refused the bytes' }))
					this.sb = sb
				} else {
					// A new placement begins a new segment: whatever the parser
					// held of the last one goes, so the offset may be set.
					if (this.ms.readyState === 'open') sb.abort()
					// A lamina of another encoder: High before, Baseline now.
					if (job.place.codecs !== this.codecs) sb.changeType(type)
				}
				this.codecs = job.place.codecs
				sb.timestampOffset = job.place.offset
			}
			if (sb === undefined) throw new Error('media before an init segment')
			sb.appendBuffer(job.bytes)
			this.adding = job
		} catch (err) {
			job.fail(err)
		}
	}
}

/**
 * ExportTiming is where one export's time went, in milliseconds. The node
 * that served it records it beside its own side of each read.
 */
interface ExportTiming {
	laminae: number
	requests: number
	bytes: number
	/** From the click to the file. */
	total_ms: number
	/** Each lamina's index and init segment, read before any media. */
	index_ms: number
	/** The media requests, one after another. */
	fetch_ms: number
	/** Summed over the media requests: sent to the response's first byte. */
	first_byte_ms: number
	/** Summed over the media requests: the first byte to the last. */
	body_ms: number
	/** Joining the fragments into one file. */
	assemble_ms: number
	/** Where to report it: the node of the first lamina, with its read token. */
	url: string
}

const seconds = (ms: number): string => `${(ms / 1000).toFixed(1)} s`

function describe(t: ExportTiming): string {
	const mb = t.bytes / 1e6
	const between = Math.max(0, t.fetch_ms - t.first_byte_ms - t.body_ms)
	return (
		`${mb.toFixed(1)} MB in ${seconds(t.total_ms)}: ` +
		`index ${seconds(t.index_ms)}, media ${seconds(t.fetch_ms)} (${t.fetch_ms > 0 ? ((mb * 8000) / t.fetch_ms).toFixed(0) : '–'} Mbit/s over ${t.requests} requests: ` +
		`waiting for first bytes ${seconds(t.first_byte_ms)}, receiving ${seconds(t.body_ms)}, between ${seconds(between)}), ` +
		`assembling ${seconds(t.assemble_ms)}`
	)
}

/** report sends the timing to the node; a lost report loses only a sample. */
function report(t: ExportTiming): void {
	const u = new URL(t.url)
	u.pathname = '/reports/export'
	const { url: _, ...body } = t
	// A text body is a simple request: no preflight before it.
	void fetch(u.toString(), { method: 'POST', body: JSON.stringify(body) }).catch(() => {})
}

/**
 * slotOf is how long a lamina of a camera may be, in ms: a segment ends at
 * the first keyframe after its duration.
 */
function slotOf(source: Source): number {
	return Number(source.profile?.durationSeconds ?? 0n) * 1000 + Number(source.profile?.keyframeIntervalMs ?? 0n)
}

/**
 * exportRange is the fragments of a range, each lamina's placed where it
 * sits on the wall clock, behind one init segment (export.ts). An incomplete
 * lamina, cut short with its producer, has no index and only an estimate of
 * its end, up to `slot` ms after its start: it is read whole first, and taken
 * up to its last whole fragment.
 */
async function exportRange(laminae: TimelineLamina[], a: number, b: number, slot: number, progress: (bytes: number) => void): Promise<{ bytes: Bytes; timing: ExportTiming }> {
	const pieces: Piece[] = []
	let n = 0
	/** cut is what of them was read to plan, and is in no media request below. */
	let cut = 0
	const onBytes = (k: number): void => {
		n += k
		progress(n)
	}
	const began = performance.now()
	const rowsIn = laminae
		.map((l) => ({
			id: hex(l.laminaId),
			key: keyOf(l),
			start: date(l.dateStarted)?.getTime() ?? 0,
			end: date(l.dateEnded)?.getTime() ?? 0,
			told: date(l.dateEnded)?.getTime() ?? 0,
			size: Number(l.size),
			url: l.url,
			available: l.state === ReadState.AVAILABLE,
			cut: l.incomplete,
		}))
		.filter((l) => l.available && l.size > 0 && l.start < b && (l.cut ? Math.max(l.end, l.start + slot) : l.end) > a)
	// Every lamina's init segment first: a change refuses the range before its megabytes come.
	// A few at a time: the node's read sessions are few and shared by all.
	const read = await mapLimit(rowsIn, 4, async (l): Promise<{ l: Lamina; meta: Meta; whole?: Bytes } | undefined> => {
		if (!l.cut) return { l, meta: (await metaOf(l))! }
		const whole = await range(l.url, 0, l.size - 1, undefined, onBytes)
		cut += whole.length
		const meta = truncated(whole)
		// Without a whole fragment there is nothing of it to play.
		return meta === undefined ? undefined : { l: { ...l, end: l.start + meta.seconds * 1000 }, meta, whole }
	})
	const kept = read.filter((x) => x !== undefined && x.l.end > a).sort((x, y) => x!.l.start - y!.l.start) as { l: Lamina; meta: Meta; whole?: Bytes }[]
	if (kept.length === 0) throw new Error('nothing stored in that range')
	const rows = kept.map((x) => x.l)
	const metas = kept.map((x) => x.meta)
	const inits = rows.map((l, i) => ({ init: metas[i]!.init.bytes, start: l.start, end: l.end }))
	if (inits.some((l) => !joins(inits[0]!.init, l.init))) throw new Apart(split(inits, a, b))
	const fetching = performance.now()
	const spent: Spent = { requests: 0, firstByte: 0, body: 0 }
	for (const [j, l] of rows.entries()) {
		const meta = metas[j]!
		const first = meta.keys[0]!
		let from = first.offset
		let to = meta.dataEnd
		for (const k of meta.keys) {
			const at = l.start + ((k.time - first.time) / meta.init.timescale) * 1000
			if (at <= a) from = k.offset
			if (at > b) {
				to = k.offset
				break
			}
		}
		// One request for the lamina's whole range: the node streams it in its
		// read chunks, and a request per megabyte only adds a round trip each.
		const whole = kept[j]!.whole
		const fragments = to <= from ? new Uint8Array(0) : whole !== undefined ? whole.subarray(from, to) : await range(l.url, from, to - 1, spent, onBytes)
		// The lamina's first key fragment came at date_started (as in play).
		pieces.push({ init: meta.init.bytes, fragments, zero: l.start - (first.time / meta.init.timescale) * 1000 })
	}

	const fetched = performance.now()
	const { bytes } = join(pieces)
	const timing: ExportTiming = {
		laminae: rows.length,
		requests: spent.requests,
		bytes: n - cut,
		total_ms: 0,
		index_ms: fetching - began,
		fetch_ms: fetched - fetching,
		first_byte_ms: spent.firstByte,
		body_ms: spent.body,
		assemble_ms: performance.now() - fetched,
		url: rows[0]!.url,
	}

	return { bytes, timing }
}
