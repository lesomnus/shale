/**
 * The small parts every page is made of: times as "how long ago", bytes and
 * bit rates in the units an operator reads, identifiers short enough to
 * recognize, and a badge for a state.
 *
 * @module
 */

import { create, type DescMessage, type DescMethodUnary, type Message, type MessageInitShape, type MessageShape } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { timestampDate, type Timestamp } from '@bufbuild/protobuf/wkt'
import { useEffect, useRef, useState } from 'react'

import type { Entry } from '@lesomnus/payday/query'
import { useApp, useCall as useCallOnce, useQuery, type Call } from '@lesomnus/payday/react'

/** Polled is a list read again and again, and how current it is. */
export type Polled<O extends Message> = Entry<O> & {
	/** When the server last answered it: undefined until it has, as for a list drawn from what the browser kept. */
	readonly asOf: number | undefined
	/** What the last read failed with, until one succeeds. */
	readonly failing: unknown
}

/** NO_ANSWER is how long a read may take before the list says it is not updated. */
const NO_ANSWER = 15_000

/**
 * usePolled is a list read again every `every` milliseconds. A row the list
 * answered with is watched and stays current on its own; what a watch
 * cannot carry is a row that was not there when the stream opened -- a host
 * that joined, a segment that was cut -- because a watch names rows rather
 * than a predicate (payday's `watch:`). Arrivals come from reading the list
 * again, which for a page of a few hundred rows is cheap.
 *
 * A read that fails leaves the last answer in place, with `failing` saying
 * why and `asOf` when that answer was so ({@link Stale} draws both). What is
 * worked out from a row's age is worked out at `asOf`, not now: a page the
 * server stopped answering does not know that a host went down.
 */
export function usePolled<I extends DescMessage, O extends DescMessage>(method: DescMethodUnary<I, O>, input: MessageInitShape<I>, every = 5000): Polled<MessageShape<O>> {
	const app = useApp()
	const entry = useQuery(method, input)
	const latest = useRef(entry)
	latest.current = entry
	const key = entry.key
	const [read, setRead] = useState<{ key: string; asOf: number | undefined; failing: unknown }>({ key, asOf: undefined, failing: undefined })
	useEffect(() => {
		let live = true
		let began: number | undefined
		const say = (v: { asOf?: number; failing: unknown }): void => {
			if (live) setRead((w) => ({ key, asOf: v.asOf ?? (w.key === key ? w.asOf : undefined), failing: v.failing }))
		}
		const poll = async (): Promise<void> => {
			if (began !== undefined) {
				if (Date.now() - began > NO_ANSWER) say({ failing: new Error('the server does not answer') })

				return
			}
			began = Date.now()
			try {
				const got = await app.queries.call(method, input, { revalidate: true })
				say({ asOf: Date.now(), failing: undefined })
				// The call reads the list again for the entities it named. An
				// answer that names none, and one after a refusal, is asked for
				// by name.
				if (live && (latest.current.state === 'error' || (none(got) && !none(latest.current.data)))) app.queries.forget(method, create(method.input, input) as Message)
			} catch (err) {
				say({ failing: err })
			} finally {
				began = undefined
			}
		}
		// Drawn from what the browser kept, or from the last visit of the page:
		// how old that is, nobody says, so it is asked at once.
		if (latest.current.state === 'ok') void poll()
		const t = setInterval(() => void poll(), every)

		return () => {
			live = false
			clearInterval(t)
		}
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [app, method, key, every])
	const pending = useRef(entry.state === 'pending' ? key : '')
	if (entry.state === 'pending') pending.current = key
	useEffect(() => {
		// The first answer of a list nothing was kept of.
		if (entry.state === 'ok' && pending.current === key) setRead((w) => (w.key === key && w.asOf !== undefined ? w : { key, asOf: Date.now(), failing: undefined }))
	}, [entry.state, key])

	const mine = read.key === key ? read : { asOf: undefined, failing: undefined }
	const data = entry.data
	// A refusal is an answer: the person may not read it any more.
	if (entry.state === 'error' && data !== undefined && !denied(entry.error)) {
		return { key, state: 'ok', data, error: undefined, rev: entry.rev, asOf: mine.asOf, failing: mine.failing ?? entry.error }
	}

	return { key, state: entry.state, data, error: entry.error, rev: entry.rev, asOf: mine.asOf, failing: mine.failing }
}

/** none says whether a list answered with nothing in it. */
function none(v: Message | undefined): boolean {
	const items = (v as { items?: unknown[] } | undefined)?.items

	return items !== undefined && items.length === 0
}

/**
 * useCall is payday's, keeping the last answer while the next is asked for
 * and when that fails. payday's empties `data` the moment a call is made, so a
 * page that reads a list with one and reads it again after a change drew
 * nothing meanwhile: the page collapsed, what was open closed, and a form
 * half filled in was gone. `state` still says a call is on its way, and
 * `error` what the last one failed with.
 */
export function useCall<I extends DescMessage, O extends DescMessage>(method: DescMethodUnary<I, O>): Call<I, O> {
	const c = useCallOnce(method)
	const last = useRef(c.data)
	if (c.data !== undefined) last.current = c.data

	return { call: c.call, state: c.state, data: last.current, error: c.error }
}

/**
 * Stale says that lists on the page are no longer being updated, since when
 * and why; nothing while they are.
 */
export function Stale(props: { of: ReadonlyArray<{ asOf: number | undefined; failing: unknown; data: unknown }> }): React.ReactNode {
	const failing = props.of.filter((v) => v.failing !== undefined && v.data !== undefined)
	if (failing.length === 0) return null
	const since = failing.reduce<number | undefined>((a, v) => (v.asOf === undefined ? a : a === undefined ? v.asOf : Math.min(a, v.asOf)), undefined)

	return (
		<p className="banner" role="status">
			Not updated since {since === undefined ? 'this page was opened' : clock(since)}: {sentence(failing[0]!.failing)}. What is shown is from then.
		</p>
	)
}

/** sentence is an error in the server's words, or the browser's. */
export function sentence(err: unknown): string {
	const s = err instanceof ConnectError ? err.rawMessage : err instanceof Error ? err.message : String(err)

	return s.replace(/\.$/, '')
}

/** clock is a moment as a clock reads it, with the date when it is not today's. */
export function clock(ms: number): string {
	const d = new Date(ms)
	const t = d.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit' })

	return d.toDateString() === new Date().toDateString() ? t : `${d.toLocaleDateString(undefined, { year: 'numeric', month: 'short', day: 'numeric' })} ${t}`
}

/** hex is an identifier as the CLI prints it: a UUID. */
export function hex(id: Uint8Array | undefined): string {
	if (id === undefined || id.length === 0) return ''
	const h = Array.from(id, (b) => b.toString(16).padStart(2, '0')).join('')
	if (h.length !== 32) return h

	return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`
}

/** short is the tail of an identifier, enough to tell rows apart. */
export function short(id: Uint8Array | undefined): string {
	const h = hex(id)

	return h.length > 12 ? h.slice(-12) : h
}

/** sameId compares two identifiers byte for byte. */
export function sameId(a: Uint8Array | undefined, b: Uint8Array | undefined): boolean {
	if (a === undefined || b === undefined || a.length !== b.length) return false
	for (let i = 0; i < a.length; i++) {
		if (a[i] !== b[i]) return false
	}

	return true
}

/** byId is a reference by identifier, the way every service takes one. */
export function byId(id: Uint8Array): { key: { case: 'id'; value: Uint8Array } } {
	return { key: { case: 'id', value: id } }
}

/** date is a protobuf timestamp as a Date, or undefined. */
export function date(ts: Timestamp | undefined): Date | undefined {
	return ts === undefined ? undefined : timestampDate(ts)
}

/** useNow is the clock, ticking every `every` milliseconds for what shows an age. */
export function useNow(every = 5000): number {
	const [now, setNow] = useState(Date.now())
	useEffect(() => {
		const t = setInterval(() => setNow(Date.now()), every)

		return () => clearInterval(t)
	}, [every])

	return now
}

/** ago is a duration in words: "12 s", "3 min", "2 h", "5 d". */
export function ago(from: Date | undefined, now: number): string {
	if (from === undefined) return 'never'
	const s = Math.max(0, Math.round((now - from.getTime()) / 1000))
	if (s < 60) return `${s} s`
	if (s < 3600) return `${Math.floor(s / 60)} min`
	if (s < 86400) return `${(s / 3600).toFixed(s < 36000 ? 1 : 0)} h`

	return `${Math.floor(s / 86400)} d`
}

/** Ago draws how long ago a time was, and keeps it current. */
export function Ago(props: { at: Timestamp | undefined; className?: string }): React.ReactNode {
	const now = useNow()
	const d = date(props.at)

	return (
		<span className={props.className} title={d?.toISOString()}>
			{d === undefined ? 'never' : `${ago(d, now)} ago`}
		</span>
	)
}

/** When draws a time as a clock reading, with the date when it is not today. */
export function When(props: { at: Timestamp | undefined }): React.ReactNode {
	const d = date(props.at)
	if (d === undefined) return <span className="dim">-</span>
	const today = new Date().toDateString() === d.toDateString()
	const t = d.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit' })

	return <span title={d.toISOString()}>{today ? t : `${d.toLocaleDateString()} ${t}`}</span>
}

/** bytes is a size in the units a disk is sold in. */
export function bytes(n: bigint | number): string {
	let v = Number(n)
	const units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB']
	let i = 0
	while (v >= 1000 && i < units.length - 1) {
		v /= 1000
		i++
	}

	return `${v.toFixed(v >= 100 || i === 0 ? 0 : 1)} ${units[i]}`
}

/** bps is a bit rate as the configuration writes it. */
export function bps(n: bigint | number): string {
	const v = Number(n)
	if (v >= 1e6) return `${(v / 1e6).toFixed(v >= 1e7 ? 0 : 1)} Mbps`
	if (v >= 1e3) return `${(v / 1e3).toFixed(0)} kbps`

	return `${v} bps`
}

/** seconds is a duration in words. */
export function seconds(s: number): string {
	if (s < 90) return `${Math.round(s)} s`
	if (s < 5400) return `${(s / 60).toFixed(1)} min`

	return `${(s / 3600).toFixed(1)} h`
}

export type Tone = 'ok' | 'warn' | 'bad' | 'dim' | 'info'

/** Badge is a state, in a color that says how much to worry. */
export function Badge(props: { tone: Tone; children: React.ReactNode; title?: string }): React.ReactNode {
	return (
		<span className={`badge badge-${props.tone}`} title={props.title}>
			{props.children}
		</span>
	)
}

/** Bar is a share of a whole, for capacity and rate against a ceiling. */
export function Bar(props: { value: number; of: number; tone?: Tone; title?: string }): React.ReactNode {
	const share = props.of > 0 ? Math.max(0, Math.min(1, props.value / props.of)) : 0

	return (
		<span className={`bar bar-${props.tone ?? 'info'}`} title={props.title}>
			<span className="bar-fill" style={{ width: `${(share * 100).toFixed(1)}%` }} />
		</span>
	)
}

/** Empty is a list with nothing in it, said plainly. */
export function Empty(props: { children: React.ReactNode }): React.ReactNode {
	return <p className="empty">{props.children}</p>
}

/**
 * denied says whether an error is the gate's refusal: the person holds no
 * role of Shale's that names the call. Where `auth.operators` reads are
 * everybody's, everybody holds the basics -- the reads and views of cameras
 * and sites -- and the hosts' reads are such a role (§33.1).
 */
export function denied(err: unknown): boolean {
	return err instanceof ConnectError && err.code === Code.PermissionDenied
}

/**
 * HOSTS_DENIED is what a page says where it may not read producers or
 * readers: what they show, and what reading them takes.
 */
export const HOSTS_DENIED =
	"You hold no role of Shale's that reads hosts: a producer's and a reader's rows show the machine's hardware identity, hostname, the address it joined from and its certificate, " +
	'so reading them is a role at roster naming them (ProducerService and ReaderService Get, List and Watch). Ask an administrator for one.'

/** Err is an error the page could not do anything about. */
export function Err(props: { error: unknown }): React.ReactNode {
	return <p className="bad">{sentence(props.error)}</p>
}

/** isId says whether a word of the address is an identifier at all. */
export function isId(s: string): boolean {
	return /^[0-9a-f]{32}$/i.test(s.replace(/-/g, ''))
}

/** NoSuch is an address that names nothing here, with the way back. */
export function NoSuch(props: { what: string; children?: React.ReactNode }): React.ReactNode {
	return (
		<>
			<p className="warn no-such">There is no such {props.what} here, or you may not see it. The address may be cut short, or it was erased.</p>
			{props.children}
		</>
	)
}

/** absent says whether an error is a row that is not there, or not for this person to see. */
export function absent(err: unknown): boolean {
	return err instanceof ConnectError && (err.code === Code.NotFound || err.code === Code.InvalidArgument)
}

/** Loading is a query not yet answered. */
export function Loading(): React.ReactNode {
	return <p className="dim">loading…</p>
}

/** confirm asks before something that cannot be undone. */
export function confirmThen(question: string, then: () => void): void {
	if (window.confirm(question)) then()
}
