/**
 * Sites: the sites the signed-in person sees, each with who sees it (its
 * kind, §33.1), and for somebody who may write a site, making one, and
 * changing the kind and the people it names.
 *
 * A site is seen by its members, by the company's people and its members,
 * or by everybody signed in; whoever sees every site sees each of them. A
 * change is seen within the ten seconds Shale keeps a person's sites.
 *
 * Whether the person may write a site is what they hold at Shale, as the
 * Tokens page reads it (`HolderService.ListKeys`). A person is added to a site
 * by the alias they are known by, since a person cannot list people
 * without a grant to; somebody Shale has never seen sign in is not found.
 *
 * A set is put into a site, or moved to another, with `SetService.Place`
 * (§7): the sets in no site under their own heading, which only whoever
 * sees every site sees, and on each site's row its sets. Only whoever sees
 * every site may; the console shows the controls to whoever holds the
 * method and says the server's refusal in its words. The confirmation
 * says who will see the set and how many recordings move with it, counted
 * first with a dry run. The move is given thirty minutes (`patient` in
 * `session.ts`), and while it runs the page says it takes as long as the set
 * is old.
 *
 * @module
 */

import { useEffect, useState, type ReactNode } from 'react'

import { Code, ConnectError } from '@connectrpc/connect'

import { ReaderService } from '../gen/shale/host_svc_pb.js'
import type { SiteMember } from '../gen/shale/member_pb.js'
import { SiteMemberService } from '../gen/shale/member_svc_pb.js'
import { HolderService, type HolderListKeysResponse } from '../gen/shale/payday/holder_svc_pb.js'
import type { Set } from '../gen/shale/set_pb.js'
import { SetService, type SetPlaced } from '../gen/shale/set_svc_pb.js'
import { SiteVisibility, type Site } from '../gen/shale/site_pb.js'
import { SiteService } from '../gen/shale/site_svc_pb.js'

import { tenantOf } from './session.js'
import { On, useSurfaces } from './surface.js'
import { Empty, Loading, byId, confirmThen, hex, short, useCall } from './ui.js'

export function Sites(): ReactNode {
	return (
		<>
			<h1>Sites</h1>
			<p className="lede">
				A site groups cameras, and says who sees them: the people it names, the company's people, or everybody signed in. Whoever sees every site
				sees each of them. A change is seen within ten seconds.
			</p>
			<On surface="tenant" note="Sites are a tenant's: sign in to the tenant API.">
				<Page />
			</On>
		</>
	)
}

/** said is what the server said, in its words. */
function said(err: unknown): string {
	return err instanceof ConnectError ? err.rawMessage : String(err)
}

/** KINDS are the three a site may be, each with who then sees it. */
const KINDS: ReadonlyArray<{ v: SiteVisibility; name: string; line: string }> = [
	{
		v: SiteVisibility.MEMBERS,
		name: 'Its members',
		line: 'The people and readers it names see its cameras, and nobody else but whoever sees every site.',
	},
	{
		v: SiteVisibility.COMPANY,
		name: "The company's people",
		line: "The company's people see its cameras -- whoever has a proved address at a mail domain the tenant names at its identity service -- and the people and readers it names.",
	},
	{
		v: SiteVisibility.EVERYBODY,
		name: 'Everybody',
		line: 'Everybody signed in to the tenant sees its cameras; a reader, only if it names it.',
	},
]

/** kindOf is a site's kind: one that says nothing is its members'. */
function kindOf(v: SiteVisibility): (typeof KINDS)[number] {
	return KINDS.find((k) => k.v === v) ?? KINDS[0]!
}

function siteName(v: Site): string {
	return v.name !== '' ? v.name : v.alias
}

const ADD = '/shale.SiteService/Add'
const PATCH = '/shale.SiteService/Patch'
const MEMBER_ADD = '/shale.SiteMemberService/Add'
const MEMBER_ERASE = '/shale.SiteMemberService/Erase'
const PLACE = '/shale.SetService/Place'

/**
 * May is what the person may change here, and why not where they may not.
 * `place` is holding the method; the server also asks that they see every
 * site, and says so when they do not.
 */
type May = { make: boolean; kind: boolean; members: boolean; place: boolean; why: string | null }

/**
 * mayOf reads what the person holds at Shale: a method held.
 */
function mayOf(v: HolderListKeysResponse | undefined, err: unknown): May {
	if (v === undefined) {
		return { make: false, kind: false, members: false, place: false, why: err === undefined ? null : `Shale could not say what you hold, so nothing here can be changed: ${said(err)}` }
	}
	const make = v.holds.includes(ADD)
	const kind = v.holds.includes(PATCH)
	const members = v.holds.includes(MEMBER_ADD) && v.holds.includes(MEMBER_ERASE)
	const place = v.holds.includes(PLACE)
	const why =
		kind && members
			? null
			: !kind && !members
				? "You see these sites, and cannot change who sees them: you hold no role of Shale's that writes a site or its members. Ask an administrator for one."
				: !kind
					? "You cannot change a site's kind: you hold no role of Shale's that writes a site. Ask an administrator for one."
					: "You cannot change a site's members: you hold no role of Shale's that adds and removes them. Ask an administrator for one."

	return { make, kind, members, place, why }
}

function Page(): ReactNode {
	const sites = useCall(SiteService.method.list)
	const sets = useCall(SetService.method.list)
	const keys = useCall(HolderService.method.listKeys)
	const [made, setMade] = useState<Site | null>(null)
	const reload = (): void => {
		sites.call({ size: 100 }).catch(() => {})
	}
	useEffect(() => {
		reload()
		sets.call({ size: 500 }).catch(() => {})
		keys.call({}).catch(() => {})
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [])
	const may = keys.state === 'pending' && keys.data === undefined ? { make: false, kind: false, members: false, place: false, why: null } : mayOf(keys.data, keys.error)
	const reloadSets = (): void => {
		sets.call({ size: 500 }).catch(() => {})
	}
	const of = (site: Site): Set[] | undefined => sets.data?.items.filter((v) => hex(v.site?.id) === hex(site.id))
	const loose = (sets.data?.items ?? []).filter((v) => v.site === undefined || v.site.id.length === 0)

	if (sites.data === undefined) {
		return sites.state === 'error' ? <p className="bad">{said(sites.error)}</p> : <Loading />
	}
	const all = sites.data.items
	const first = may.make ? 'A site is made first, below, and then a set is put in it.' : 'A site is made first, by somebody who may write sites, and then a set is put in it.'

	return (
		<>
			{may.why !== null && <p className="warn none-held">{may.why}</p>}
			{sites.state === 'error' && <p className="banner">The sites could not be read again, so these may be out of date: {said(sites.error)}</p>}
			{sets.state === 'error' && <p className="banner">The sets could not be read{sets.data === undefined ? '' : ' again, so these may be out of date'}: {said(sets.error)}</p>}
			{loose.length > 0 && (
				<section className="loose">
					<h2>Sets in no site</h2>
					<p className="dim">Only whoever sees every site sees these sets and what they recorded. Put one in a site to show it to the people the site shows its cameras to.</p>
					<ul className="sets">
						{loose.map((v) => (
							<li key={hex(v.id)}>
								<Placing set={v} sites={all} may={may} moved={reloadSets} />
							</li>
						))}
					</ul>
					{all.length === 0 && <p className="warn">{first}</p>}
				</section>
			)}
			{all.length === 0 ? (
				<Empty>You see no site. A camera in no site is seen by whoever sees every site alone.{loose.length === 0 && ` ${first}`}</Empty>
			) : (
				<div className="wrap">
					<table className="sites">
						<thead>
							<tr>
								<th>site</th>
								<th>cameras' sets</th>
								<th>who sees it</th>
								<th>members</th>
							</tr>
						</thead>
						<tbody>
							{all.map((v) => (
								<Row key={hex(v.id)} site={v} sets={of(v)} sites={all} may={may} changed={reload} moved={reloadSets} />
							))}
						</tbody>
					</table>
				</div>
			)}
			{made !== null && (
				<p className="dim">
					{siteName(made)} is made.
					{!all.some((v) => hex(v.id) === hex(made.id)) &&
						' You do not see it yet: a new site is seen within ten seconds, by the people its kind shows it to and whoever sees every site. Open this page again to see it.'}
				</p>
			)}
			{may.make && (
				<Making
					made={(v) => {
						setMade(v)
						reload()
					}}
				/>
			)}
		</>
	)
}

/** Making is a new site: its alias, its name and its kind, its members' unless said otherwise. */
function Making(props: { made: (v: Site) => void }): ReactNode {
	const s = useSurfaces()
	const tenant = tenantOf(s.sessions.tenant?.session.who ?? '')
	const add = useCall(SiteService.method.add)
	const [alias, setAlias] = useState('')
	const [name, setName] = useState('')
	const [kind, setKind] = useState<SiteVisibility>(SiteVisibility.MEMBERS)
	const make = (): void => {
		add
			.call({ tenant: { key: { case: 'alias', value: tenant } }, alias: alias.trim(), name: name.trim(), visibility: kind })
			.then((v) => {
				setAlias('')
				setName('')
				props.made(v)
			})
			.catch(() => {})
	}

	return (
		<section>
			<h2>Make a site</h2>
			<form
				className="card make"
				onSubmit={(e) => {
					e.preventDefault()
					if (alias.trim() !== '' && add.state !== 'pending') make()
				}}
			>
				<label>
					alias <input value={alias} onChange={(e) => setAlias(e.target.value)} placeholder="hall" />
				</label>
				<label>
					name <input value={name} onChange={(e) => setName(e.target.value)} placeholder="The hall" /> <span className="dim">· what the page shows; the alias, if empty</span>
				</label>
				<fieldset>
					<legend>who sees it</legend>
					{KINDS.map((k) => (
						<label key={k.v}>
							<input type="radio" name="kind-new" checked={kind === k.v} onChange={() => setKind(k.v)} /> {k.name} <span className="dim">· {k.line}</span>
						</label>
					))}
				</fieldset>
				<div className="toolbar">
					<button type="submit" className="primary" disabled={alias.trim() === '' || add.state === 'pending'}>
						make
					</button>
				</div>
				{add.state === 'error' && <p className="bad">{said(add.error)}</p>}
			</form>
		</section>
	)
}

function Row(props: { site: Site; sets: Set[] | undefined; sites: Site[]; may: May; changed: () => void; moved: () => void }): ReactNode {
	const { site, may } = props
	const patch = useCall(SiteService.method.patch)
	const kind = kindOf(site.visibility)
	const [chosen, setChosen] = useState<SiteVisibility>(kind.v)
	useEffect(() => setChosen(kind.v), [kind.v])
	const save = (): void => {
		const to = kindOf(chosen)
		confirmThen(`Make ${siteName(site)} seen by ${to.name.toLowerCase()}? ${to.line} It is so within ten seconds.`, () =>
			patch
				.call({ ref: byId(site.id), visibility: chosen, dateUpdatedForce: true })
				.then(props.changed)
				.catch(() => {}),
		)
	}

	return (
		<tr>
			<td>
				<b>{siteName(site)}</b> <span className="dim mono">{site.alias}</span>
			</td>
			<td>
				<details>
					<summary>
						{props.sets === undefined ? 'sets' : `${props.sets.length} ${props.sets.length === 1 ? 'set' : 'sets'}`}
					</summary>
					{props.sets === undefined ? (
						<Loading />
					) : props.sets.length === 0 ? (
						<p className="dim">No set is in it.</p>
					) : (
						<ul className="sets">
							{props.sets.map((v) => (
								<li key={hex(v.id)}>
									<Placing set={v} sites={props.sites} may={may} moved={props.moved} />
								</li>
							))}
						</ul>
					)}
				</details>
			</td>
			<td>
				{may.kind ? (
					<fieldset className="kinds">
						{KINDS.map((k) => (
							<label key={k.v}>
								<input type="radio" name={`kind-${hex(site.id)}`} checked={chosen === k.v} onChange={() => setChosen(k.v)} /> {k.name}{' '}
								<span className="dim">· {k.line}</span>
							</label>
						))}
						<div className="toolbar">
							<button type="button" className="primary" disabled={chosen === kind.v || patch.state === 'pending'} onClick={save}>
								save
							</button>
						</div>
						{patch.state === 'error' && <p className="bad">{said(patch.error)}</p>}
					</fieldset>
				) : (
					<>
						{kind.name} <span className="dim">· {kind.line}</span>
					</>
				)}
			</td>
			<td>
				<Members site={site} may={may} />
			</td>
		</tr>
	)
}

/** Members is who a site names, read on demand, with *remove* and *add* for who may. */
function Members(props: { site: Site; may: May }): ReactNode {
	const { site, may } = props
	const s = useSurfaces()
	const tenant = tenantOf(s.sessions.tenant?.session.who ?? '')
	const list = useCall(SiteMemberService.method.list)
	const add = useCall(SiteMemberService.method.add)
	const [open, setOpen] = useState(false)
	const [alias, setAlias] = useState('')
	const [note, setNote] = useState<string | null>(null)
	const reload = (): void => {
		list.call({ filters: [{ site: byId(site.id) }], size: 500 }).catch(() => {})
	}
	useEffect(() => {
		if (open) reload()
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [open])

	// `@acme/bob` or `bob`, in the signed-in person's tenant.
	const typed = alias.trim().replace(/^@[^/]*\//, '').replace(/^@/, '')
	const join = (): void => {
		setNote(null)
		add
			.call({
				tenant: { key: { case: 'alias', value: tenant } },
				site: byId(site.id),
				holder: { key: { case: 'slug', value: { alias: typed, tenant: { key: { case: 'alias', value: tenant } } } } },
			})
			.then(() => {
				setAlias('')
				setNote(`@${tenant}/${typed} now sees ${siteName(site)}, within ten seconds.`)
				reload()
			})
			.catch((err: unknown) => {
				setNote(
					err instanceof ConnectError && err.code === Code.NotFound
						? `Nobody called @${tenant}/${typed} was found: Shale knows a person once they have signed in here, by the alias they sign in with.`
						: said(err),
				)
			})
	}

	return (
		<details onToggle={(e) => setOpen((e.target as HTMLDetailsElement).open)}>
			<summary>{list.data === undefined ? 'members' : `${list.data.items.length} ${list.data.items.length === 1 ? 'member' : 'members'}`}</summary>
			{list.state === 'error' ? (
				<p className="bad">
					{list.error instanceof ConnectError && list.error.code === Code.PermissionDenied
						? "You may not read who a site names: you hold no role of Shale's that reads its members."
						: said(list.error)}
				</p>
			) : list.data === undefined ? (
				open && <Loading />
			) : list.data.items.length === 0 ? (
				<p className="dim">It names nobody.</p>
			) : (
				<ul className="members">
					{list.data.items.map((m) => (
						<Member key={hex(m.id)} m={m} site={site} may={may} removed={reload} />
					))}
				</ul>
			)}
			{may.members && (
				<form
					className="toolbar"
					onSubmit={(e) => {
						e.preventDefault()
						if (typed !== '' && add.state !== 'pending') join()
					}}
				>
					<input value={alias} onChange={(e) => setAlias(e.target.value)} placeholder={`@${tenant}/alias`} aria-label="add a member" />
					<button type="submit" disabled={typed === '' || add.state === 'pending'}>
						add
					</button>
				</form>
			)}
			{note !== null && <p className="dim">{note}</p>}
		</details>
	)
}

/** Member is one membership: the person by their alias, or the reader by its alias, where the person may read them. */
function Member(props: { m: SiteMember; site: Site; may: May; removed: () => void }): ReactNode {
	const { m, site, may } = props
	const holder = useCall(HolderService.method.get)
	const reader = useCall(ReaderService.method.get)
	const erase = useCall(SiteMemberService.method.erase)
	const s = useSurfaces()
	const tenant = tenantOf(s.sessions.tenant?.session.who ?? '')
	useEffect(() => {
		if (m.holder !== undefined) holder.call({ ref: byId(m.holder.id) }).catch(() => {})
		else if (m.reader !== undefined) reader.call({ ref: byId(m.reader.id) }).catch(() => {})
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [hex(m.id)])
	const who =
		m.holder !== undefined
			? holder.data !== undefined
				? `@${tenant}/${holder.data.alias}`
				: `a person, ${short(m.holder.id)}`
			: reader.data !== undefined
				? `the reader ${reader.data.alias}`
				: `a reader, ${short(m.reader?.id)}`

	return (
		<li>
			{who}{' '}
			{may.members && (
				<button
					type="button"
					className="danger"
					disabled={erase.state === 'pending'}
					onClick={() =>
						confirmThen(`Remove ${who} from ${siteName(site)}? They stop seeing it within ten seconds, unless its kind shows it to them.`, () =>
							erase.call(byId(m.id)).then(props.removed, () => {}),
						)
					}
				>
					remove
				</button>
			)}
			{erase.state === 'error' && <span className="bad"> {said(erase.error)}</span>}
		</li>
	)
}

function setName(v: Set): string {
	return v.name !== '' ? v.name : v.alias
}

/** counted is what a dry run said moves with a set, in words. */
function counted(m: SetPlaced | undefined): string {
	const n = (v: bigint | undefined, one: string, many: string): string => `${v ?? 0n} ${v === 1n ? one : many}`

	const managed =
		(m?.cameraAssignments ?? 0n) > 0n
			? `, and the camera network it is on with ${n(m?.cameraDevices, 'device', 'devices')}, its credentials, policies and presets, and its worker`
			: ''

	return `${n(m?.laminae, 'recording', 'recordings')} (and ${n(m?.sources, 'camera', 'cameras')}, ${n(m?.attempts, 'upload attempt', 'upload attempts')}, ${n(m?.producers, 'producer', 'producers')}${managed})`
}

/**
 * Placing is one set, with a choice of the sites it is not in and a button
 * that puts it there, for who may: a dry run first, for the confirmation's
 * count, then the move.
 */
function Placing(props: { set: Set; sites: Site[]; may: May; moved: () => void }): ReactNode {
	const { set, may } = props
	const place = useCall(SetService.method.place)
	const here = hex(set.site?.id)
	const others = props.sites.filter((v) => hex(v.id) !== here && v.dateErased === undefined)
	const [to, setTo] = useState<string>('')
	const [note, setNote] = useState<string | null>(null)
	const [placing, setPlacing] = useState<string | null>(null)
	const target = others.find((v) => hex(v.id) === to)
	const from = props.sites.find((v) => hex(v.id) === here)
	const go = (): void => {
		if (target === undefined) return
		setNote(null)
		place
			.call({ set: byId(set.id), site: byId(target.id), dryRun: true })
			.then((dry) => {
				if (dry.refused.length > 0) {
					setNote(`${setName(set)} cannot be put in ${siteName(target)}: ${dry.refused.join('; ')}`)
					return
				}
				const kind = kindOf(target.visibility)
				const left =
					from === undefined
						? 'Until now only whoever sees every site sees it.'
						: `Whoever sees it through ${siteName(from)} alone no longer does.`
				confirmThen(
					`Put ${setName(set)} in ${siteName(target)}? ${kind.line} That is so for everything it ever recorded: ${counted(dry.moved)} move with it. ${left} It is so within ten seconds.` +
						((dry.moved?.cameraAssignments ?? 0n) > 0n
							? ' Its camera network moves with it. A producer built before #353 is refused its cameras\' next credential until it is restarted; one built from it on needs nothing.'
							: ''),
					() => {
						setPlacing(siteName(target))
						place
							.call({ set: byId(set.id), site: byId(target.id) })
							.then((done) => {
								setNote(`${setName(set)} is in ${siteName(target)}: ${counted(done.moved)} moved.`)
								setTo('')
								props.moved()
							})
							.catch(() => {})
							.finally(() => setPlacing(null))
					},
				)
			})
			.catch(() => {})
	}

	return (
		<>
			<b>{setName(set)}</b> <span className="dim mono">{set.alias}</span>
			{may.place && others.length > 0 && (
				<span className="toolbar">
					<select value={to} onChange={(e) => setTo(e.target.value)} aria-label={`a site for ${setName(set)}`}>
						<option value="">{here === '' ? 'put in a site…' : 'move to a site…'}</option>
						{others.map((v) => (
							<option key={hex(v.id)} value={hex(v.id)}>
								{siteName(v)} · {kindOf(v.visibility).name}
							</option>
						))}
					</select>
					<button type="button" disabled={target === undefined || place.state === 'pending'} onClick={go}>
						{here === '' ? 'place' : 'move'}
					</button>
				</span>
			)}
			{placing !== null && (
				<p className="dim">
					Placing {setName(set)} in {placing}… This takes as long as the set is old, since everything it ever recorded moves with it: minutes, for one that has
					recorded for long. Keep this page open; until it is done, nothing has moved.
				</p>
			)}
			{place.state === 'error' && <p className="bad">{said(place.error)}</p>}
			{note !== null && <p className="dim">{note}</p>}
		</>
	)
}
