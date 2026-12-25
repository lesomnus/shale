/**
 * Live: every camera of a set, played through the relay the CP assigned its
 * producer (§39.4). `Live` answers a WHEP URL and a view token per source; the
 * page posts an SDP offer to the relay and plays the answer, and asks `Live`
 * again before the token lapses.
 *
 * In the sandbox there is no camera behind the relay it plays: each source
 * is drawn by this page itself, a moving scene on a canvas, so the wall can
 * be looked at and tested without a byte of real video.
 *
 * @module
 */

import { useCallback, useEffect, useRef, useState, type ReactNode, type RefObject } from 'react'

import { useRow } from '@lesomnus/payday/react'
import { key } from '@lesomnus/payday/store'

import { Source as SourceEntity } from '../gen/entities.js'
import type { LiveSource } from '../gen/shale/set_svc_pb.js'
import type { Source } from '../gen/shale/set_pb.js'
import { SetService, SourceService } from '../gen/shale/set_svc_pb.js'

import { app } from './client.js'
import { PickSet, unhex } from './segments.js'
import { report, supported, transform, type Report } from './timing.js'
import { On, useSurfaces } from './surface.js'
import { Badge, Empty, Err, Loading, NoSuch, Stale, absent, byId, date, hex, isId, short, usePolled, type Tone } from './ui.js'

export function Live(props: { set: string | undefined }): ReactNode {
	return (
		<>
			<h1>Live</h1>
			<p className="lede">The cameras of a set as they are now, through the relay. Nothing is recorded here, and nothing here is missed by the recording.</p>
			<On surface="tenant" note="Watching is a tenant's: sign in to the tenant API.">
				{props.set === undefined ? (
					<PickSet to="live" />
				) : !isId(props.set) ? (
					<NoSuch what="set">
						<PickSet to="live" />
					</NoSuch>
				) : (
					<Wall key={props.set} id={unhex(props.set)} />
				)}
			</On>
		</>
	)
}

/** LiveFeed is what `Live` last answered for a set, and how that goes. */
export interface LiveFeed {
	/** The cameras, as last answered: an ask that fails leaves them. */
	readonly sources: LiveSource[] | undefined
	/** What the last ask failed with, until one succeeds. */
	readonly error: unknown
	/** When `sources` was answered. */
	readonly asOf: number | undefined
	/** refresh asks again now, for a token the relay refused or a relay that is gone. */
	readonly refresh: () => void
}

/** Asked again no sooner than this after the last answer, however many players ask. */
const REFRESH = 5_000

/**
 * useLive asks `Live` for a set, and again before its tokens lapse. An ask
 * that fails leaves the cameras as they were, since what plays needs nothing
 * of the control plane until its token ends, and is made again in ten seconds.
 */
export function useLive(id: Uint8Array): LiveFeed {
	const s = useSurfaces()
	const transport = s.sessions.tenant?.session.transport
	const [state, setState] = useState<Omit<LiveFeed, 'refresh'>>({ sources: undefined, error: undefined, asOf: undefined })
	const again = useRef<(() => void) | undefined>(undefined)
	useEffect(() => {
		if (transport === undefined) return
		let stop = false
		let timer: ReturnType<typeof setTimeout> | undefined
		let asking = false
		let last = 0
		const later = (wait: number): void => {
			if (timer !== undefined) clearTimeout(timer)
			timer = setTimeout(() => void ask(), wait)
		}
		const ask = async (): Promise<void> => {
			if (asking || stop) return
			asking = true
			try {
				const r = await app(transport).set.live({ ref: byId(id) })
				if (stop) return
				setState({ sources: r.sources, error: undefined, asOf: Date.now() })
				// Again a minute before the earliest token lapses, and not
				// sooner than every ten seconds.
				const exp = Math.min(...r.sources.map((v) => date(v.dateExpired)?.getTime() ?? Infinity))
				later(Number.isFinite(exp) ? Math.max(10_000, exp - Date.now() - 60_000) : 5 * 60_000)
			} catch (err) {
				if (stop) return
				setState((v) => ({ ...v, error: err }))
				later(10_000)
			} finally {
				asking = false
				last = Date.now()
			}
		}
		again.current = () => {
			if (!asking) later(Math.max(0, last + REFRESH - Date.now()))
		}
		void ask()

		return () => {
			stop = true
			again.current = undefined
			if (timer !== undefined) clearTimeout(timer)
		}
	}, [transport, hex(id)])
	const refresh = useCallback(() => again.current?.(), [])

	return { ...state, refresh }
}

function Wall(props: { id: Uint8Array }): ReactNode {
	const set = usePolled(SetService.method.get, { ref: byId(props.id) }, 15_000)
	// For the cameras' names, which `Live` does not say.
	const names = usePolled(SourceService.method.list, { filters: [{ set: byId(props.id) }], size: 200 }, 15_000)
	const live = useLive(props.id)
	if (set.state === 'error' && set.data === undefined) {
		return absent(set.error) ? (
			<NoSuch what="set">
				<PickSet to="live" />
			</NoSuch>
		) : (
			<Err error={set.error} />
		)
	}
	if (live.sources === undefined && live.error !== undefined) return <Err error={live.error} />
	// The names come first, so that no camera is drawn as its identifier and renamed.
	if (set.data === undefined || live.sources === undefined || names.state === 'pending') return <Loading />

	return (
		<>
			<h2>{set.data.alias}</h2>
			<Stale of={[{ asOf: live.asOf, failing: live.error, data: live.sources }]} />
			{live.sources.length === 0 && <Empty>This set has no camera yet.</Empty>}
			<div className="wall">
				{[...live.sources]
					.sort((a, b) => a.ordinal - b.ordinal)
					.map((v) => (
						<Player key={key(v.sourceId)} set={props.id} source={v} refresh={live.refresh} />
					))}
			</div>
		</>
	)
}

export type Status = { tone: Tone; text: string }

/** Player is one camera: WHEP against the relay, or the sandbox's own scene. */
function Player(props: { set: Uint8Array; source: LiveSource; refresh: () => void }): ReactNode {
	const v = props.source
	const src = useRow<Source>(SourceEntity.typeName, v.sourceId)
	const video = useRef<HTMLVideoElement>(null)
	const [status, setStatus] = useState<Status>({ tone: 'dim', text: 'connecting' })
	const [delay, setDelay] = useState<number | undefined>(undefined)
	// The sandbox's relay is played by the page: there is no byte of video
	// behind its address, and the wall is what is being looked at.
	const fake = useSurfaces().mode.kind === 'sandbox'
	const name = src?.alias ?? short(v.sourceId)

	useEffect(() => {
		const el = video.current
		if (el === null || !fake) return

		return fakeScene(el, name, setStatus)
	}, [fake, name])
	useWhep(video, v.whepUrl, v.viewToken, setStatus, !fake, { onDelay: setDelay, refresh: props.refresh })

	return (
		<div className="player">
			<video ref={video} autoPlay playsInline muted controls />
			<div className="under">
				<b>
					{name}
					<span className="dim"> #{v.ordinal}</span>
				</b>
				<Badge tone={status.tone}>{status.text}</Badge>
				{delay !== undefined && (
					<span className="dim" title="from the producer having a frame to this page showing it, the median of the last ten seconds (§39.4)">
						{(delay / 1000).toFixed(2)} s behind
					</span>
				)}
				<a className="dim" href={`#/playback/${hex(props.set)}/${hex(v.sourceId)}`} title="the last minutes, and the recordings">
					rewind
				</a>
			</div>
		</div>
	)
}

/** WAITS are how long a camera that stopped waits before it is opened again: longer each time, up to half a minute. */
const WAITS = [1000, 2000, 4000, 8000, 15_000, 30_000]
/** A connection that says it is disconnected often recovers by itself; one that has not after this is opened again. */
const LOST = 5_000
/** A session that played this long before it stopped begins with the first wait again. */
const HELD = 30_000

/**
 * useWhep keeps one WHEP session on a video element while `on`: opened for
 * the URL and renewed with each fresh token the page is handed (§39.4), since
 * the relay ends a session with its token. A session that stops -- the relay
 * went away, or will not renew it, or refused the offer -- is opened again,
 * each time after a longer wait, until it plays. A token the relay refused is
 * asked for anew first (`refresh`), and so is the address, which the control
 * plane changes when it moves a camera to another relay.
 */
export function useWhep(
	video: RefObject<HTMLVideoElement | null>,
	url: string | undefined,
	token: string | undefined,
	setStatus: (s: Status) => void,
	on: boolean,
	opts: { onDelay?: (ms: number | undefined) => void; refresh?: () => void } = {},
): void {
	const session = useRef<Whep | null>(null)
	const latest = useRef({ token, opts })
	latest.current = { token, opts }
	const tries = useRef(0)
	/** Why the next opening is waited for: a fresh token ends the wait of a refused one only. */
	const waiting = useRef<'refused' | 'gone' | undefined>(undefined)
	const [again, setAgain] = useState(0)
	useEffect(() => {
		tries.current = 0
	}, [on, url])
	useEffect(() => {
		const el = video.current
		if (!on || el === null || url === undefined || latest.current.token === undefined) return
		waiting.current = undefined
		let timer: ReturnType<typeof setTimeout> | undefined
		let since: number | undefined
		const s = whep(
			el,
			url,
			latest.current.token,
			(v) => {
				if (v.tone === 'ok') since ??= Date.now()
				setStatus(v)
			},
			(why, refused) => {
				if (timer !== undefined || session.current !== s) return
				if (since !== undefined && Date.now() - since > HELD) tries.current = 0
				const wait = WAITS[Math.min(tries.current, WAITS.length - 1)]!
				tries.current++
				waiting.current = refused ? 'refused' : 'gone'
				// The token, or the relay itself, may not be the camera's any more.
				if (refused || tries.current > 1) latest.current.opts.refresh?.()
				latest.current.opts.onDelay?.(undefined)
				setStatus({ tone: 'warn', text: `${why}; trying again in ${wait / 1000} s` })
				s.close()
				timer = setTimeout(() => setAgain((n) => n + 1), wait)
			},
			(ms) => latest.current.opts.onDelay?.(ms),
		)
		session.current = s

		return () => {
			if (timer !== undefined) clearTimeout(timer)
			if (session.current === s) session.current = null
			s.close()
		}
	}, [on, url, again])
	useEffect(() => {
		const s = session.current
		if (s === null || token === undefined || waiting.current === 'gone') return
		void s.renew(token).then((ok) => {
			if (!ok && session.current === s) setAgain((n) => n + 1)
		})
	}, [token])
}

/** Whep is one WHEP session. */
export interface Whep {
	close: () => void
	/** renew hands the session a fresh token; false when the relay would not take it. */
	renew: (token: string) => Promise<boolean>
}

/**
 * whep plays one source through the relay, as web/live.html does. Where the
 * browser can, the session is timed (§39.4): the relay marks each frame, and
 * the page reports how long frames took to show, telling `onDelay` too.
 * `onDown` is told once it plays no more, why, and whether the relay refused
 * the token.
 */
export function whep(el: HTMLVideoElement, url: string, token: string, setStatus: (s: Status) => void, onDown: (why: string, refused: boolean) => void, onDelay?: (ms: number) => void): Whep {
	const pc = new RTCPeerConnection()
	let session: string | null = null
	let closed = false
	let current = token
	let playing: MediaStream | undefined
	let lost: ReturnType<typeof setTimeout> | undefined
	const base = url.slice(0, url.indexOf('/whep/'))
	const video = pc.addTransceiver('video', { direction: 'recvonly' })
	pc.addTransceiver('audio', { direction: 'recvonly' })
	const timed = supported()
	let measuring: Report | undefined
	let unlisten: (() => void) | undefined
	if (timed) unlisten = transform(video.receiver, (t) => measuring?.frame(t))
	const down = (why: string, refused = false): void => {
		if (!closed) onDown(why, refused)
	}
	pc.ontrack = (ev) => {
		const stream = ev.streams[0]
		if (stream === undefined || closed || stream === playing) return
		playing = stream
		el.srcObject = stream
		// An element without `autoplay` shows nothing until it is told to.
		void el.play().catch(() => {})
	}
	pc.onconnectionstatechange = () => {
		if (closed) return
		if (lost !== undefined) clearTimeout(lost)
		lost = undefined
		switch (pc.connectionState) {
			case 'connected':
				setStatus({ tone: 'ok', text: 'live' })
				break
			case 'failed':
			case 'closed':
				down('the relay is gone')
				break
			case 'disconnected':
				setStatus({ tone: 'warn', text: 'the relay does not answer' })
				lost = setTimeout(() => down('the relay does not answer'), LOST)
				break
			default:
				setStatus({ tone: 'dim', text: pc.connectionState === 'new' ? 'connecting' : pc.connectionState })
		}
	}
	const opened = (async (): Promise<void> => {
		try {
			const offer = await pc.createOffer()
			await pc.setLocalDescription(offer)
			await new Promise<void>((r) => {
				if (pc.iceGatheringState === 'complete') r()
				else pc.onicegatheringstatechange = () => pc.iceGatheringState === 'complete' && r()
			})
			if (closed) return
			setStatus({ tone: 'dim', text: 'asking the relay' })
			const offerUrl = new URL(url, location.href)
			if (timed) offerUrl.searchParams.set('timing', '1')
			let resp: Response
			try {
				resp = await fetch(offerUrl, {
					method: 'POST',
					headers: { 'Content-Type': 'application/sdp', Authorization: 'Shale ' + token },
					body: pc.localDescription?.sdp ?? '',
				})
			} catch {
				down('the relay cannot be reached')

				return
			}
			if (resp.status !== 201) {
				down(`the relay said ${resp.status} ${(await resp.text()).trim()}`.slice(0, 80), resp.status === 401 || resp.status === 403)

				return
			}
			session = resp.headers.get('Location')
			const answer = await resp.text()
			if (closed) {
				// Closed while the relay was answering: it holds a session nobody watches.
				if (session !== null) void fetch(base + session, { method: 'DELETE' }).catch(() => {})

				return
			}
			await pc.setRemoteDescription({ type: 'answer', sdp: answer })
			// A relay that predates timing says nothing of it, and its frames
			// carry no SEI to read.
			if (timed && resp.headers.get('Shale-Timing') === '1' && session !== null && !closed) {
				const at = base + session + '/timing'
				measuring = report(
					el,
					async (body) => {
						const r = await fetch(at, { method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: 'Shale ' + current }, body })
						if (!r.ok) return undefined

						return (await r.json()) as { received: number; replied: number }
					},
					(ms) => onDelay?.(ms),
				)
			}
		} catch (err) {
			down(String(err).slice(0, 80))
		}
	})()

	return {
		close: () => {
			if (closed) return
			closed = true
			if (lost !== undefined) clearTimeout(lost)
			measuring?.stop()
			unlisten?.()
			if (session !== null) {
				void fetch(base + session, { method: 'DELETE' }).catch(() => {})
			}
			pc.close()
			// Only what this session put there: a recording may play on the
			// element by now, and setting `srcObject` at all unloads it.
			if (playing !== undefined && el.srcObject === playing) el.srcObject = null
		},
		renew: async (token) => {
			if (token === current) return true
			await opened
			if (closed || session === null) return false
			try {
				const resp = await fetch(base + session, { method: 'PATCH', headers: { Authorization: 'Shale ' + token } })
				if (resp.status !== 204) return false
			} catch {
				return false
			}
			current = token

			return true
		},
	}
}

/**
 * fakeScene is the sandbox's camera: a canvas with the time, the camera's
 * name and something moving, captured as a stream the video element plays
 * like any other.
 */
function fakeScene(el: HTMLVideoElement, name: string, setStatus: (s: Status) => void): () => void {
	const canvas = document.createElement('canvas')
	canvas.width = 640
	canvas.height = 360
	const ctx = canvas.getContext('2d')
	if (ctx === null) {
		setStatus({ tone: 'bad', text: 'no canvas' })

		return () => {}
	}
	const started = performance.now()
	let raf = 0
	let last = 0
	const draw = (t: number): void => {
		raf = requestAnimationFrame(draw)
		if (t - last < 1000 / 15) return
		last = t
		const s = (t - started) / 1000
		ctx.fillStyle = '#1b2230'
		ctx.fillRect(0, 0, 640, 360)
		// A floor and a wall, so it reads as a room.
		ctx.fillStyle = '#2a3446'
		ctx.fillRect(0, 240, 640, 120)
		// Something that moves: a box crossing the room.
		const xPos = ((s * 60) % 760) - 60
		ctx.fillStyle = '#c9a15a'
		ctx.fillRect(xPos, 200, 60, 50)
		ctx.fillStyle = '#7a5f2f'
		ctx.fillRect(xPos + 10, 210, 40, 30)
		// A little noise, as a camera has.
		for (let i = 0; i < 80; i++) {
			ctx.fillStyle = `rgba(255,255,255,${(Math.random() * 0.08).toFixed(3)})`
			ctx.fillRect(Math.random() * 640, Math.random() * 360, 2, 2)
		}
		ctx.fillStyle = '#e8e6e1'
		ctx.font = '16px system-ui, sans-serif'
		ctx.fillText(name, 12, 26)
		ctx.font = '14px ui-monospace, monospace'
		ctx.fillText(new Date().toISOString().replace('T', ' ').slice(0, 19), 12, 348)
		ctx.fillStyle = '#e25d4a'
		ctx.beginPath()
		ctx.arc(624, 20, 5, 0, Math.PI * 2)
		ctx.fill()
	}
	raf = requestAnimationFrame(draw)
	const stream = canvas.captureStream(15)
	el.srcObject = stream
	setStatus({ tone: 'ok', text: 'live (sandbox)' })

	return () => {
		cancelAnimationFrame(raf)
		for (const t of stream.getTracks()) t.stop()
		el.srcObject = null
	}
}
