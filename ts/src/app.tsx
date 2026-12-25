/**
 * The shell: the pages down the side, the page in the middle, and who is
 * signed in where. Routing is the hash, so a build served from the app itself
 * works from any path.
 *
 * @module
 */

import { useEffect, useState, type ReactNode } from 'react'

import { Cameras } from './cameras.js'
import { Devices } from './devices.js'
import { Hosts } from './hosts.js'
import { Live } from './live.js'
import { Playback } from './playback.js'
import { Segments } from './segments.js'
import { Sites } from './sites.js'
import { SurfacesProvider, useSurfaces, type Mode, type Opened } from './surface.js'
import { Tokens } from './tokens.js'

/** Route is the hash: its words, and what it says beside them after a `?`. */
interface Route {
	readonly parts: string[]
	readonly query: string
}

/** useHash is the route: the hash, split on slashes. */
function useHash(): Route {
	const read = (): Route => {
		const [path, query] = location.hash.replace(/^#\/?/, '').split('?', 2)

		return { parts: (path ?? '').split('/').filter((v) => v !== ''), query: query ?? '' }
	}
	const [route, setRoute] = useState(read)
	useEffect(() => {
		const on = (): void => setRoute(read())
		window.addEventListener('hashchange', on)

		return () => window.removeEventListener('hashchange', on)
	}, [])

	return route
}

const PAGES: ReadonlyArray<{ path: string; title: string }> = [
	{ path: 'cameras', title: 'Cameras' },
	{ path: 'segments', title: 'Segments' },
	{ path: 'live', title: 'Live' },
	{ path: 'playback', title: 'Playback' },
	{ path: 'sites', title: 'Sites' },
	{ path: 'hosts', title: 'Hosts' },
	{ path: 'devices', title: 'Devices' },
	{ path: 'tokens', title: 'Tokens' },
]

export function Console(props: { mode: Mode; initial: Partial<Record<'tenant' | 'cluster', Opened>> }): ReactNode {
	return (
		<SurfacesProvider mode={props.mode} initial={props.initial}>
			<Shell />
		</SurfacesProvider>
	)
}

function Shell(): ReactNode {
	const { parts, query } = useHash()
	const page = parts[0] ?? 'cameras'
	const s = useSurfaces()

	let body: ReactNode
	switch (page) {
		case 'hosts':
			body = <Hosts />
			break
		case 'devices':
			body = <Devices />
			break
		case 'sites':
			body = <Sites />
			break
		case 'tokens':
			body = <Tokens />
			break
		case 'segments':
			body = <Segments set={parts[1]} />
			break
		case 'live':
			body = <Live set={parts[1]} />
			break
		case 'playback':
			body = <Playback set={parts[1]} source={parts[2]} query={query} />
			break
		case 'cameras':
			body = <Cameras />
			break
		default:
			body = (
				<>
					<h1>No such page</h1>
					<p className="lede no-such">
						The console has no page <code>{page.slice(0, 80)}</code>. The pages it has are in the menu; it begins at <a href="#/cameras">Cameras</a>.
					</p>
				</>
			)
	}

	return (
		<div className="shell">
			<nav className="side">
				<div className="brand">
					shale
					<small>{s.mode.kind === 'sandbox' ? 'sandbox' : 'console'}</small>
				</div>
				{PAGES.map((p) => (
					<a key={p.path} href={`#/${p.path}`} className={page === p.path ? 'current' : ''} {...(page === p.path ? { 'aria-current': 'page' as const } : {})}>
						{p.title}
					</a>
				))}
				<div className="who">
					{(['tenant', 'cluster'] as const).map((surface) => {
						const v = s.sessions[surface]

						return (
							<span key={surface}>
								{surface}: {v === undefined ? <span className="dim">not signed in</span> : v.session.who}{' '}
								{v !== undefined && (
									<button type="button" onClick={() => void s.signOut(surface)}>
										out
									</button>
								)}
							</span>
						)
					})}
				</div>
			</nav>
			<main>{body}</main>
		</div>
	)
}
