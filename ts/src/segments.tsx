/**
 * Segments arriving: the laminae of one set as they are allocated, uploaded
 * and committed (§12), watched so a row that changes state changes here, and
 * the last hour of each source as a strip, laminae and gaps with their
 * reasons (§19).
 *
 * @module
 */

import { useEffect, useRef, useState, type ReactNode } from 'react'

import { useRow } from '@lesomnus/payday/react'
import { key } from '@lesomnus/payday/store'

import { Source as SourceEntity } from '../gen/entities.js'
import { LaminaSkipReason, LaminaState, type Lamina } from '../gen/shale/lamina_pb.js'
import { GapReason, LaminaService, ReadState, type LaminaListResponse, type TimelineGap, type TimelineLamina, type TimelineSource } from '../gen/shale/lamina_svc_pb.js'
import type { Source } from '../gen/shale/set_pb.js'
import { SetService, SourceService } from '../gen/shale/set_svc_pb.js'

import { tenantOf } from './session.js'
import { On, useSurfaces } from './surface.js'
import { useTimeline } from './timeline.js'
import { Badge, Empty, Err, Loading, NoSuch, Stale, When, absent, byId, bytes, clock, date, hex, isId, seconds, short, usePolled, type Tone } from './ui.js'

export function Segments(props: { set: string | undefined }): ReactNode {
	return (
		<>
			<h1>Segments</h1>
			<p className="lede">Every segment a producer cut, as its lamina: allocated, then committed by a node, or skipped, or lost.</p>
			<On surface="tenant" note="Laminae belong to a tenant: sign in to the tenant API.">
				{props.set === undefined ? (
					<PickSet to="segments" />
				) : !isId(props.set) ? (
					<NoSuch what="set">
						<PickSet to="segments" />
					</NoSuch>
				) : (
					<OfSet key={props.set} id={unhex(props.set)} />
				)}
			</On>
		</>
	)
}

/** unhex is the inverse of `hex`: a UUID back to its bytes. */
export function unhex(s: string): Uint8Array {
	const h = s.replace(/-/g, '')
	const out = new Uint8Array(h.length / 2)
	for (let i = 0; i < out.length; i++) out[i] = parseInt(h.slice(2 * i, 2 * i + 2), 16)

	return out
}

/** PickSet lists the sets, for a page reached without one. */
export function PickSet(props: { to: string }): ReactNode {
	const s = useSurfaces()
	const tenant = tenantOf(s.sessions.tenant?.session.who ?? '')
	const sets = usePolled(SetService.method.list, { filters: [{ tenant: { key: { case: 'alias', value: tenant } } }], size: 200 }, 15_000)
	if (sets.state === 'error') return <Err error={sets.error} />
	if (sets.data === undefined) return <Loading />
	if (sets.data.items.length === 0) return <Empty>No set yet.</Empty>

	return (
		<ul>
			{sets.data.items.map((v) => (
				<li key={key(v.id)}>
					<a href={`#/${props.to}/${hex(v.id)}`}>{v.alias}</a>
					{v.name !== '' && <span className="dim"> · {v.name}</span>}
				</li>
			))}
		</ul>
	)
}

function state(v: Lamina): { tone: Tone; text: string } {
	switch (v.state) {
		case LaminaState.PENDING:
			return { tone: 'info', text: 'in progress' }
		case LaminaState.COMMITTED:
			return v.incomplete ? { tone: 'warn', text: 'committed, incomplete' } : { tone: 'ok', text: 'committed' }
		case LaminaState.SKIPPED:
			return { tone: 'dim', text: v.skipReason === LaminaSkipReason.DARK ? 'skipped: dark' : 'skipped' }
		case LaminaState.LOST:
			return { tone: 'bad', text: 'lost' }
		case LaminaState.DELETING:
		case LaminaState.DELETED:
			return { tone: 'dim', text: 'deleted' }
		default:
			return { tone: 'dim', text: '?' }
	}
}

function SourceName(props: { id: Uint8Array | undefined }): ReactNode {
	const s = useRow<Source>(SourceEntity.typeName, props.id)

	return <>{s?.alias ?? <span className="dim mono">{short(props.id)}</span>}</>
}

/**
 * SIZES are how many of the newest laminae are read: more on asking, up to
 * what one answer holds. The newest are not segments yet: a producer has its
 * laminae allocated minutes ahead (docs/04-write-path.md, "Pre-allocation"), and those are counted, not listed.
 */
const SIZES = [250, 500, 1000]
/** FEW is how many started segments are too few to show for a set allocated far ahead. */
const FEW = 50

function OfSet(props: { id: Uint8Array }): ReactNode {
	const [more, setMore] = useState(0)
	const size = SIZES[more]!
	const set = usePolled(SetService.method.get, { ref: byId(props.id) }, 15_000)
	// For the cameras' names, which a lamina and a timeline do not say.
	const names = usePolled(SourceService.method.list, { filters: [{ set: byId(props.id) }], size: 200 }, 15_000)
	// The newest first: a set's laminae are listed from the first it ever recorded otherwise.
	const laminae = usePolled(LaminaService.method.list, { filters: [{ set: byId(props.id) }], size, reverse: true }, more === 0 ? 5000 : 15_000)
	// What is listed stays while a longer list is asked for.
	const last = useRef<LaminaListResponse | undefined>(undefined)
	if (laminae.data !== undefined) last.current = laminae.data
	const list = laminae.data ?? last.current
	const now = Date.now()
	const started = list?.items.filter((v) => (date(v.dateStarted ?? v.dateCreated)?.getTime() ?? 0) <= now) ?? []
	const few = laminae.data !== undefined && laminae.data.next !== '' && started.length < FEW && more < SIZES.length - 1
	useEffect(() => {
		if (few) setMore((v) => Math.min(v + 1, SIZES.length - 1))
	}, [few, more])
	if (set.state === 'error' && set.data === undefined) {
		return absent(set.error) ? (
			<NoSuch what="set">
				<PickSet to="segments" />
			</NoSuch>
		) : (
			<Err error={set.error} />
		)
	}
	if (laminae.state === 'error' && list === undefined) return <Err error={laminae.error} />
	if (set.data === undefined || list === undefined || names.state === 'pending') return <Loading />

	const rows = [...started].sort((a, b) => (date(b.dateStarted)?.getTime() ?? 0) - (date(a.dateStarted)?.getTime() ?? 0))

	return (
		<>
			<Stale of={[laminae]} />
			<h2>
				{set.data.alias} · the last hour
			</h2>
			<Strips set={props.id} />
			<h2>{set.data.alias} · segments</h2>
			{rows.length === 0 ? (
				<Empty>Nothing recorded yet.</Empty>
			) : (
				<div className="wrap">
					<table>
						<thead>
							<tr>
								<th>camera</th>
								<th>started</th>
								<th>length</th>
								<th>state</th>
								<th>size</th>
								<th>key</th>
							</tr>
						</thead>
						<tbody>
							{rows.map((v) => {
								const st = state(v)
								const a = date(v.dateStarted)
								const b = date(v.dateEnded)

								return (
									<tr key={key(v.id)}>
										<td>
											<SourceName id={v.source?.id} />
										</td>
										<td>
											<When at={v.dateStarted} />
										</td>
										<td className="num">
											{a !== undefined && b !== undefined ? seconds((b.getTime() - a.getTime()) / 1000) : <span className="dim">open</span>}
											{v.endedEstimated && <span className="dim"> ~</span>}
										</td>
										<td>
											<Badge tone={st.tone}>{st.text}</Badge>
										</td>
										<td className="num">{v.size > 0n ? bytes(v.size) : <span className="dim">-</span>}</td>
										<td className="dim mono">{v.laminaKey.split('/').pop()?.slice(0, 13)}</td>
									</tr>
								)
							})}
						</tbody>
					</table>
				</div>
			)}
			{list.items.length > started.length && (
				<p className="dim ahead">
					{(list.items.length - started.length).toLocaleString()}
					{started.length === 0 && list.next !== '' ? ' or more' : ''} more are allocated for the minutes to come, and are listed as they begin.
				</p>
			)}
			{list.next !== '' && (
				<div className="toolbar older">
					{more < SIZES.length - 1 ? (
						<button type="button" disabled={laminae.data === undefined && laminae.state === 'pending'} onClick={() => setMore(more + 1)}>
							{laminae.data === undefined && laminae.state === 'pending' ? 'reading…' : 'older'}
						</button>
					) : null}
					<span className="dim">
						the newest {rows.length.toLocaleString()} are listed; <a href={`#/playback/${hex(props.id)}`}>Playback</a> goes to any moment
					</span>
				</div>
			)}
		</>
	)
}

const HOUR = 3_600_000

/** Strips is the last hour of every source of a set, its end read again each minute; the strip stays while it is. */
function Strips(props: { set: Uint8Array }): ReactNode {
	const [to, setTo] = useState(() => Date.now())
	useEffect(() => {
		const t = setInterval(() => setTo(Date.now()), 60_000)

		return () => clearInterval(t)
	}, [])
	const from = to - HOUR
	const tl = useTimeline({ set: props.set }, from, to)
	if (tl.data === undefined) return tl.error !== undefined ? <Err error={tl.error} /> : <Loading />

	return (
		<>
			<Stale of={[{ asOf: tl.asOf, failing: tl.error, data: tl.data }]} />
			<div className="legend">
				<span>
					<i style={{ background: 'var(--ok)' }} /> stored
				</span>
				<span>
					<i className="cut" /> cut short
				</span>
				<span>
					<i style={{ background: 'var(--warn)' }} /> unavailable
				</span>
				<span>
					<i style={{ background: 'var(--info)', opacity: 0.6 }} /> in progress
				</span>
				<span>
					<i style={{ background: '#2b2f52' }} /> dark
				</span>
				<span>
					<i style={{ background: 'var(--bad)' }} /> lost
				</span>
				<span>
					<i style={{ background: 'var(--dim-bg)', border: '1px solid var(--line)' }} /> not received
				</span>
			</div>
			<div className="wrap">
				<table className="strips">
					<tbody>
						{[...tl.data.sources]
							.sort((a, b) => a.ordinal - b.ordinal)
							.map((s) => (
								<tr key={key(s.sourceId)}>
									<td className="camera">
										<SourceName id={s.sourceId} />
									</td>
									<td>
										<Strip source={s} from={tl.data!.from} to={tl.data!.to} />
									</td>
								</tr>
							))}
					</tbody>
				</table>
			</div>
		</>
	)
}

export function gapClass(r: GapReason): string {
	switch (r) {
		case GapReason.IN_PROGRESS:
			return 'gap-in-progress'
		case GapReason.DARK:
			return 'gap-dark'
		case GapReason.LOST:
			return 'gap-lost'
		case GapReason.DELETED:
			return 'gap-deleted'
		case GapReason.UNAVAILABLE:
			return 'unavailable'
		default:
			return 'gap-not-received'
	}
}

/** Run is laminae side by side that are drawn as one, because each is too narrow to tell from the next. */
export interface Run {
	a: number
	b: number
	available: boolean
	n: number
	size: bigint
	/** Cut short with its producer. */
	incomplete: boolean
	/** Where it ends is an estimate. */
	estimated: boolean
}

export function runClass(r: Run): string {
	return !r.available ? 'unavailable' : r.incomplete ? 'lamina cut' : 'lamina'
}

/** runTitle is what a run says on hover. */
export function runTitle(r: Run): string {
	const what = `${clock(r.a)} – ${r.estimated ? 'about ' : ''}${clock(r.b)} · ${r.n > 1 ? `${r.n} segments, ` : ''}${bytes(r.size)}`

	return r.incomplete ? `${what} · cut short: the producer stopped before the end of ${r.n > 1 ? 'each' : 'this segment'}${r.estimated ? ', and when is an estimate until it is played' : ''}` : what
}

/** gapTitle is what a gap says on hover. */
export function gapTitle(g: TimelineGap): string {
	const why: Partial<Record<GapReason, string>> = {
		[GapReason.IN_PROGRESS]: 'still being stored, not yet available',
		[GapReason.DARK]: 'dark: nothing was stored on purpose',
		[GapReason.LOST]: 'lost',
		[GapReason.DELETED]: 'deleted',
		[GapReason.UNAVAILABLE]: 'stored, and unavailable now',
	}

	return `${clock(date(g.dateFrom)?.getTime() ?? 0)} – ${clock(date(g.dateTo)?.getTime() ?? 0)} · ${why[g.reason] ?? 'nothing recorded'}`
}

/**
 * runs is what of the laminae an axis `w` wide draws between two moments: a
 * day of a camera is thousands of them. One cut short is not drawn as one
 * with whole ones, nor over the next, which the estimate of its end may
 * reach; `ended` is where it does end, when that is known.
 */
export function runs(laminae: readonly TimelineLamina[], from: number, to: number, w: number, ended: (l: TimelineLamina) => number | undefined = () => undefined): Run[] {
	const px = (to - from) / w
	const out: Run[] = []
	for (const [i, l] of laminae.entries()) {
		const a = date(l.dateStarted)?.getTime()
		const known = l.incomplete ? ended(l) : undefined
		let b = known ?? date(l.dateEnded)?.getTime()
		if (a === undefined || b === undefined) continue
		const next = l.incomplete ? date(laminae[i + 1]?.dateStarted)?.getTime() : undefined
		if (next !== undefined && next > a) b = Math.min(b, next)
		if (b <= from || b <= a || a >= to) continue
		const available = l.state === ReadState.AVAILABLE
		const last = out[out.length - 1]
		if (last !== undefined && b - a < 3 * px && last.available === available && last.incomplete === l.incomplete && a - last.b < px) {
			last.b = Math.max(last.b, b)
			last.n++
			last.size += l.size
			last.estimated ||= l.incomplete && known === undefined
		} else out.push({ a, b, available, n: 1, size: l.size, incomplete: l.incomplete, estimated: l.incomplete && known === undefined })
	}

	return out
}

function Strip(props: { source: TimelineSource; from: number; to: number }): ReactNode {
	const w = 1000
	const span = props.to - props.from
	const x = (ms: number): number => Math.max(0, Math.min(w, ((ms - props.from) / span) * w))
	const rects: ReactNode[] = []
	for (const g of props.source.gaps) {
		const a = date(g.dateFrom)?.getTime()
		const b = date(g.dateTo)?.getTime()
		if (a === undefined || b === undefined) continue
		rects.push(
			<rect key={`g${a}`} className={gapClass(g.reason)} x={x(a)} y={0} width={Math.max(1, x(b) - x(a))} height={22}>
				<title>{gapTitle(g)}</title>
			</rect>,
		)
	}
	for (const r of runs(props.source.laminae, props.from, props.to, w)) {
		rects.push(
			<rect key={`l${r.a}`} className={runClass(r)} x={x(r.a)} y={r.incomplete ? 11 : 2} width={Math.max(r.incomplete ? 2 : 1, x(r.b) - x(r.a) - 0.5)} height={r.incomplete ? 9 : 18} rx={1}>
				<title>{runTitle(r)}</title>
			</rect>,
		)
	}

	return (
		<svg className="strip" viewBox={`0 0 ${w} 22`} preserveAspectRatio="none">
			{rects}
		</svg>
	)
}
