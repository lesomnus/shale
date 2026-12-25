// test/console.mjs: the console's pages against APIs this test answers (§40),
// in headless Chromium: what each keeps while it reads again, what it says
// when a read fails or the session ends, and that it lists the newest, by
// name, whole. Needs `npx playwright install chromium` and nothing else.
//
//   node test/console.mjs [part of a test's name]
import { HOUR, MINUTE, SECOND, check, failures, hexOf, id, iso, refuse, start, until } from './page.mjs'

const app = await start(process.env.OUT ?? 'test/shots-console')
const only = process.argv[2]

const SET = id(8)
const cameras = [1, 2, 3].map((n) => ({ id: id(100 + n), alias: `demo-0${n}`, ordinal: n - 1, set: { id: SET }, contentType: 'video/mp4', profile: { maxBitrate: '2000000', durationSeconds: '17', keyframeIntervalMs: '2000' } }))
const set = { id: SET, alias: 'cam-set' }
const later = (ms) => new Promise((r) => setTimeout(r, ms))

/** laminae is every segment of a camera from one time to another. */
function laminae(camera, from, to, every, first) {
	const out = []
	for (let at = from, i = 0; at + every <= to; at += every, i++) {
		out.push({ laminaId: id(first + i), dateStarted: iso(at), dateEnded: iso(at + every), size: '4000000', url: `http://node.test/${first + i}`, state: 'READ_STATE_AVAILABLE' })
	}

	return { camera, out }
}
/** timeline answers as the server does: at most a thousand, oldest first, and where the next goes on. */
const timeline = (byCamera, most = 1000) => (body) => {
	const from = Date.parse(body.dateFrom)
	const to = Date.parse(body.dateTo)
	const mine = byCamera.filter((c) => body.set !== undefined || body.source.id === c.camera.id)
	const all = mine.flatMap((c) => c.out.filter((l) => Date.parse(l.dateStarted) < to && Date.parse(l.dateEnded) > from).map((l) => ({ c, l }))).sort((a, b) => a.l.dateStarted.localeCompare(b.l.dateStarted))
	const at = Number(body.after || 0)
	const page = all.slice(at, at + most)

	return {
		sources: mine.map((c) => ({ sourceId: c.camera.id, ordinal: c.camera.ordinal, laminae: page.filter((v) => v.c === c).map((v) => v.l) })),
		next: at + most < all.length ? String(at + most) : '',
	}
}
const setPages = {
	'/shale.SetService/Get': () => set,
	'/shale.SetService/List': () => ({ items: [set] }),
	'/shale.SourceService/List': () => ({ items: cameras }),
}
/** reach is how far to the right the first strip is filled, of its width. */
const reach = (page, of) =>
	page.evaluate((of) => {
		const r = [...document.querySelectorAll(`${of} rect.lamina`)]

		return r.length === 0 ? 0 : Math.max(...r.map((v) => v.x.baseVal.value + v.width.baseVal.value)) / 1000
	}, of)

const tests = {
	async 'the address: an unknown page and an identifier that is not one'() {
		const page = await app.open({ ...setPages, '/shale.SetService/Get': () => refuse('not_found', 'set: not found') })
		await page.go('nope')
		await until('an unknown page says so', async () => (await page.locator('main h1').textContent()) === 'No such page')
		check('and lights no page in the menu', (await page.locator('.side a.current').count()) === 0)
		for (const where of ['live', 'segments', 'playback']) {
			await page.go(`${where}/zzz`)
			await until(`${where}: a word that is no identifier is said to name nothing`, async () => (await page.locator('.no-such').count()) === 1 && (await page.locator(`a[href="#/${where}/${hexOf(SET)}"]`).count()) === 1)
			await page.go(`${where}/${hexOf(id(77))}`)
			await until(`${where}: a set that is not there too, with the sets that are`, async () => (await page.locator('.no-such').count()) === 1 && (await page.locator(`a[href="#/${where}/${hexOf(SET)}"]`).count()) === 1)
			check(`${where}: and not in Connect's words`, !(await page.locator('main').innerText()).includes('[not_found]'))
		}
	},

	async 'segments: the newest first, by their cameras’ names, and older on asking'() {
		const now = Date.now()
		// Oldest first, as the server lists them, and the last thirty allocated for later.
		const rows = Array.from({ length: 700 }, (_, i) => ({ id: id(1000 + i), source: { id: cameras[i % 3].id }, set: { id: SET }, state: i < 670 ? 'LAMINA_STATE_COMMITTED' : 'LAMINA_STATE_PENDING', dateStarted: iso(now - (670 - i) * 20 * SECOND + (i < 670 ? 0 : 5 * MINUTE)), dateEnded: iso(now - (669 - i) * 20 * SECOND), size: `${4_000_000 + i}`, laminaKey: `a/b/row-${i}` }))
		const page = await app.open({
			...setPages,
			'/shale.LaminaService/List': (b) => {
				const all = b.reverse === true ? [...rows].reverse() : rows
				const n = b.size ?? 100

				return { items: all.slice(0, n), next: n < all.length ? 'more' : '' }
			},
			'/shale.LaminaService/Timeline': timeline(cameras.map((c, i) => laminae(c, now - HOUR, now - MINUTE, 17 * SECOND, 5000 + i * 1000))),
		})
		await page.go(`segments/${hexOf(SET)}`)
		const keys = page.locator('main table:not(.strips) tbody tr td:last-child')
		await until('the newest segment that began is listed first', async () => (await keys.first().textContent()) === 'row-669')
		check('and what is allocated ahead is counted', (await keys.count()) === 220 && (await page.locator('.ahead').textContent()).startsWith('30 more'))
		check('each camera by its name, on the first page opened', (await page.locator('main table tbody tr td:first-child').allTextContents()).every((v) => /^demo-0[123]$/.test(v)))
		let least = 220
		await page.click('.older button')
		await until('older lists more of them, and the list never empties', async () => {
			const n = await keys.count()
			least = Math.min(least, n)

			return n === 470 && least === 220
		})
	},

	async 'timelines: past a thousand segments, and drawn while they are read again'() {
		const now = Date.now()
		let hold = 0
		const answer = timeline(cameras.map((c, i) => laminae(c, now - HOUR, now + HOUR, 2 * SECOND, 10_000 + i * 5000)))
		const page = await app.open(
			{ ...setPages, '/shale.LaminaService/List': () => ({ items: [] }), '/shale.SetService/Live': () => ({ sources: [] }), '/shale.LaminaService/Timeline': async (b) => (await later(hold), answer(b)) },
			{ clock: true },
		)
		await page.go(`segments/${hexOf(SET)}`)
		await until('segments: the hour is drawn to its newest', async () => (await reach(page, '.strips')) > 0.98)
		await page.go(`playback/${hexOf(SET)}/${hexOf(cameras[0].id)}?span=6h`)
		await until('playback: so is the axis', async () => (await reach(page, '.axis')) > 0.98)
		// Each reads its end again as the clock moves; a slow server leaves it as it was.
		for (const [where, of, hash] of [['segments', '.strips', `segments/${hexOf(SET)}`], ['playback', '.axis', `playback/${hexOf(SET)}/${hexOf(cameras[0].id)}`]]) {
			hold = 0
			await page.go(hash)
			await until(`${where}: drawn`, async () => (await reach(page, of)) > 0.95)
			hold = 1500
			const before = page.asked.filter((v) => v.path.endsWith('/Timeline')).length
			await page.clock.fastForward(61_000)
			let least = 1
			await until(`${where}: read again`, async () => {
				least = Math.min(least, await reach(page, of))

				return page.asked.filter((v) => v.path.endsWith('/Timeline')).length > before
			})
			for (let i = 0; i < 10; i++) {
				least = Math.min(least, await reach(page, of))
				await later(100)
			}
			check(`${where}: and never blank while it was`, least > 0.9, `${least}`)
		}
	},

	async 'hosts: where each is, the rest of it on asking, and one that does not say'() {
		const at = iso(Date.now() - 5 * SECOND)
		const host = (n, alias, rest) => ({ id: id(n), alias, hostname: alias, state: 'HOST_STATE_ADOPTED', dateSeen: at, ...rest })
		const page = await app.open({
			...setPages,
			'/shale.ProducerService/List': () => ({
				items: [
					host(201, 'pi', {
						set: { id: SET },
						interfaces: [
							{ name: 'eth0', addresses: ['10.1.2.80/24'], mac: '02:00:00:00:00:01', kind: 'HOST_INTERFACE_KIND_LAN', defaultRoute: true },
							{ name: 'tailscale0', addresses: ['100.64.0.3/32'], kind: 'HOST_INTERFACE_KIND_VPN' },
						],
						network: { address: '10.1.2.80', addresses: 'eth0=10.1.2.80 tailscale0=100.64.0.3', observedAddress: '203.0.113.7', dateObserved: iso(Date.now() - HOUR) },
					}),
					host(202, 'older', {}),
				],
			}),
			'/shale.ReaderService/List': () => ({ items: [host(203, 'wall', { network: { observedAddress: '203.0.113.9', dateObserved: at } })] }),
		})
		await page.go('hosts')
		const row = (name) => page.locator('tr', { hasText: name })
		await until('a producer by the address to try first', async () => (await row('pi').locator('summary').innerText()) === '10.1.2.80')
		check('and the rest is not drawn until asked for', !(await row('pi').innerText()).includes('100.64.0.3'))
		await row('pi').locator('summary').click()
		const all = await row('pi').locator('.where').innerText()
		check('asked, every address and what it is', all.includes('100.64.0.3 tailscale0 · VPN') && all.includes('10.1.2.80 eth0 · default route · 02:00:00:00:00:01'), all)
		check('and the one the control plane sees it at', all.includes('seen from 203.0.113.7'), all)
		check('a host that does not say is said not to', (await row('older').locator('.where').innerText()) === 'address not reported')
		await row('wall').locator('summary').click()
		check('and where it is seen from all the same', (await row('wall').locator('.where').innerText()).includes('seen from 203.0.113.9'))
		await page.shot('hosts-where')
		await page.go('cameras')
		await until('Cameras names it beside the producer', async () => (await page.locator('.toolbar').first().innerText()).includes('10.1.2.80'))
	},

	async 'tokens: what is asked for a new list is shown, and so is a refusal'() {
		let refusal
		const lists = []
		const methods = ['/shale.SetService/List', '/shale.SetService/Get']
		const page = await app.open({
			'/shale.HolderService/ListKeys': async () => (await later(300), { holds: methods, reads: methods, narrowed: methods, keys: [], remembered: '30s' }),
			'/shale.ReachService/List': () => ({ items: lists }),
			'/shale.SiteService/List': () => ({ items: [] }),
			'/shale.SourceService/List': () => ({ items: cameras }),
			'/shale.ReachService/Add': (b) => {
				lists.push({ id: id(500 + lists.length), name: b.name, cameras: b.cameras })

				return lists.at(-1)
			},
			'/shale.HolderService/BeginKey': async () => {
				await later(600)

				return refusal ?? { approveAt: 'http://roster.test/device', userCode: 'ABCD-EFGH', handle: 'h', interval: '60s' }
			},
		})
		await page.context().route('http://roster.test/**', (r) => r.fulfill({ body: 'say yes' }))
		await page.go('tokens')
		await page.waitForSelector('.make')
		const make = async (name) => {
			await page.fill('.make > label input', name)
			await page.check('.which input[type=radio] >> nth=1')
			if (await page.locator('.which select').inputValue() !== 'new') await page.selectOption('.which select', 'new')
			await page.fill('.new-list input', `list of ${name}`)
			await page.locator('.camera input').first().check()
			await page.click('.make button.primary')
		}
		refusal = refuse('failed_precondition', 'the identity service would not')
		await make('first')
		await until('a refusal is shown', async () => (await page.locator('.make .bad').textContent()).includes('the identity service would not'))
		check('and the name typed is still there', (await page.inputValue('.make > label input')) === 'first')
		refusal = undefined
		await make('second')
		await until('the code to say yes to is shown', async () => (await page.locator('.waiting code').textContent()) === 'ABCD-EFGH')
		await page.shot('tokens-new-list')
	},

	async 'sites: a change keeps the page as it was, and the page fits a phone'() {
		const long = 'A site whose name is very long indeed, because the installer wrote the whole address of the building and the floor in it, Seoul'
		const sites = [{ id: id(601), alias: 'hall', name: 'The hall', visibility: 'SITE_VISIBILITY_MEMBERS' }, { id: id(602), alias: 'yard', name: long, visibility: 'SITE_VISIBILITY_COMPANY' }]
		const holds = ['SiteService/Add', 'SiteService/Patch', 'SiteMemberService/Add', 'SiteMemberService/Erase', 'SetService/Place'].map((v) => `/shale.${v}`)
		const members = []
		let slow = 0
		const page = await app.open(
			{
				'/shale.SiteService/List': async () => (await later(slow), { items: sites }),
				'/shale.SetService/List': async () => (await later(slow), { items: [{ ...set, site: { id: id(601) } }, { id: id(9), alias: 'loose' }] }),
				'/shale.HolderService/ListKeys': () => ({ holds, reads: [], narrowed: [], keys: [], remembered: '30s' }),
				'/shale.SiteMemberService/List': () => ({ items: members }),
				'/shale.SiteMemberService/Add': () => {
					members.push({ id: id(700), site: { id: id(601) }, holder: { id: id(701) } })

					return members[0]
				},
				'/shale.HolderService/Get': () => ({ id: id(701), alias: 'bob' }),
				'/shale.SiteService/Patch': (b) => ({ ...sites[0], visibility: b.visibility }),
				'/shale.SiteService/Add': (b) => {
					sites.push({ id: id(603), alias: b.alias, name: b.name ?? '', visibility: 'SITE_VISIBILITY_MEMBERS' })

					return sites.at(-1)
				},
			},
			{ width: 390 },
		)
		await page.go('sites')
		await page.waitForSelector('table.sites')
		check('a long name does not widen the page', (await page.wide()) <= 0, `${await page.wide()} px over`)
		const tops = await page.locator('table.sites tr:nth-child(1) .kinds label').evaluateAll((v) => v.map((e) => [e.getBoundingClientRect().left, e.getBoundingClientRect().top]))
		check('each kind is on a line of its own', new globalThis.Set(tops.map((t) => t[0])).size === 1 && new globalThis.Set(tops.map((t) => t[1])).size === 3, JSON.stringify(tops))
		await page.setViewportSize({ width: 1440, height: 900 })
		const wide = await page.locator('table.sites tr:nth-child(1) .kinds label').evaluateAll((v) => v.map((e) => e.getBoundingClientRect().top))
		check('on a wide page too', new globalThis.Set(wide).size === 3, JSON.stringify(wide))
		await page.setViewportSize({ width: 390, height: 900 })
		await page.shot('sites-390')

		const row = page.locator('table.sites tbody tr').first()
		await row.locator('summary').nth(0).click()
		await row.locator('summary').nth(1).click()
		await row.locator('td:last-child input').fill('bob')
		await row.locator('td:last-child input').press('Enter')
		await until('Enter adds the member', async () => (await row.locator('.members li').textContent()).includes('@acme/bob'))
		await page.fill('.card.make input >> nth=1', 'half typed')
		slow = 1200
		await row.locator('.kinds input').nth(2).check()
		const asked = page.asked.length
		await row.locator('.kinds button').click()
		await until('the kind is saved and the sites read again', async () => page.asked.slice(asked).some((v) => v.path.endsWith('SiteService/List')))
		const during = []
		for (let i = 0; i < 8; i++) {
			during.push(await page.evaluate(() => [document.querySelectorAll('table.sites tbody tr').length, document.querySelectorAll('table.sites details[open]').length, document.querySelector('table.sites summary')?.textContent, document.querySelectorAll('.card.make input')[1]?.value].join('|')))
			await later(100)
		}
		check('meanwhile nothing closes, empties or is forgotten', during.every((v) => v === '2|2|1 set|half typed'), during.find((v) => v !== '2|2|1 set|half typed'))
		slow = 0
		await page.fill('.card.make input >> nth=0', 'gate')
		await page.press('.card.make input >> nth=0', 'Enter')
		await until('Enter makes the site', async () => (await page.locator('table.sites tbody tr').count()) === 3)
	},

	async 'cameras: a server that stops answering is not a producer that is down'() {
		let mode = 'up'
		const seen = Date.now()
		const answer = (v) => () => (mode === 'up' ? v() : mode === 'fails' ? refuse('unavailable', 'upstream is gone') : refuse('unauthenticated', 'no session'))
		const producer = () => ({ id: id(801), alias: 'pi', hostname: 'pi', state: 'HOST_STATE_ADOPTED', set: { id: SET }, dateSeen: iso(seen), dateUpdated: iso(seen), status: { sources: cameras.map((c) => ({ sourceId: c.id, inputUp: true, frameRate: 30, measuredBitrate: '1950000', maxBitrate: '2000000', keyframeIntervalMs: '2000' })) } })
		const job = (n, stage, more = {}) => ({ id: id(900 + n), binding: { id: id(950 + n) }, stage, dateCreated: iso(seen - HOUR), dateUpdated: iso(seen - HOUR + n), ...more })
		const long = 'a_failure_code_nobody_shortened_and_that_goes_on_for_longer_than_a_card_is_wide'
		const page = await app.open(
			{
				'/session': () => (mode === 'lapsed' ? { status: 401 } : { who: '@acme/admin', identity: 'test', sso: false, operator: false }),
				'/shale.SetService/List': answer(() => ({ items: [set] })),
				'/shale.SourceService/List': answer(() => ({ items: cameras })),
				'/shale.ProducerService/List': answer(() => ({ items: [producer()] })),
				'/shale.CameraDeviceService/List': answer(() => ({ items: [] })),
				'/shale.CameraBindingService/List': answer(() => ({ items: [] })),
				'/shale.CameraJobService/List': answer(() => ({
					items: [
						// Newest first: camera 1 failed, and camera 2 failed before a job that went well.
						job(1, 'CAMERA_JOB_STAGE_FAILED', { observed: { code: long } }),
						job(2, 'CAMERA_JOB_STAGE_ACTIVE'),
						{ ...job(3, 'CAMERA_JOB_STAGE_FAILED', { observed: { code: 'replaced_since' } }), binding: { id: id(952) } },
						job(4, 'CAMERA_JOB_STAGE_VERIFYING', { retry: { failures: 16, code: 'media_mismatch', parked: true, dateFailed: iso(seen - HOUR) }, observed: { warnings: [{ code: 'media_mismatch', field: 'bitrate', requested: '4000000', applied: '2048000' }] } }),
					],
				})),
			},
			{ clock: true, width: 390 },
		)
		await page.go('cameras')
		const main = () => page.locator('main').innerText()
		await until('three cameras record', async () => (await page.locator('.badge-ok', { hasText: /^recording$/ }).count()) === 3)
		check('a rate just under its ceiling is no warning', (await page.locator('.rate .bar-warn').count()) === 0 && (await page.locator('.rate .bar-ok').count()) === 3)
		const lines = await page.locator('.rate').evaluateAll((v) => v.map((e) => e.getBoundingClientRect().height))
		check('and is on one line', lines.every((h) => h < 24), JSON.stringify(lines))
		check('a camera opens its recordings', (await page.locator(`.card a[href="#/playback/${hexOf(SET)}/${hexOf(cameras[1].id)}"]`).count()) === 1)
		const text = await main()
		check('a job that failed is listed with why', text.includes(`failed: ${long}`))
		check('and not one a later job replaced', !text.includes('replaced_since'))
		check('bit rates are in the units people read', text.includes('asked 4.0 Mbps, measured 2.0 Mbps'), text)
		check('and nothing is wider than the phone', (await page.wide()) <= 0, `${await page.wide()} px over`)
		const nav = await page.evaluate(() => document.querySelector('.side').getBoundingClientRect().height)
		check('nor is the menu taller than its links', nav < 220, `${nav} px`)
		await page.shot('cameras-390')

		mode = 'fails'
		await page.clock.fastForward(3 * MINUTE)
		await until('it says since when it is not updated, and why', async () => /Not updated since .*upstream is gone/.test(await main()))
		await page.clock.fastForward(3 * MINUTE)
		await later(300)
		check('and calls nothing down', !/producer down/.test(await main()), await main())
		await page.shot('cameras-not-updated')
		mode = 'up'
		await page.clock.fastForward(20 * SECOND)
		await until('it goes on once the server answers', async () => !(await main()).includes('Not updated since'))
		await until('and then a producer not heard from is down', async () => (await main()).includes('producer down'))

		mode = 'lapsed'
		await page.clock.fastForward(20 * SECOND)
		await until('a session that ended asks to sign in', async () => (await page.locator('form.sign-in .lapsed').textContent()).includes('@acme/admin'))
		check('and the menu says nobody is', (await page.locator('.side .who').innerText()).includes('tenant: not signed in'))
		await page.shot('cameras-lapsed')
	},

	async 'devices: a disk names its node, and its light goes on and off'() {
		const labels = {}
		const devices = () => ({ items: [1, 2].map((n) => ({ id: id(300 + n), alias: `d${n}`, slot: `bay ${n}`, node: { id: id(310) }, health: n === 1 ? 'DEVICE_HEALTH_QUARANTINED' : 'DEVICE_HEALTH_HEALTHY', labels: n === 2 ? { ...labels } : {}, dateUpdated: iso(Date.now()) })) })
		const page = await app.open({
			'/shale.DeviceService/List': devices,
			'/shale.SinkService/List': () => ({ items: [] }),
			'/shale.NodeService/List': async () => (await later(500), { items: [{ id: id(310), alias: 'hector' }] }),
			'/shale.DeviceService/Locate': (b) => {
				labels['shale.io/locate'] = b.off === true ? '' : 'on'

				return devices().items[1]
			},
			'/shale.DeviceService/Retire': () => devices().items[0],
		})
		await page.go('devices')
		await page.waitForSelector('main table')
		check('by its name, on the first page opened', (await page.locator('main table tbody td').first().textContent()) === 'hector')
		const button = page.locator('main table .locate button')
		await button.click()
		await until('locate says the bay is lit', async () => (await button.textContent()) === 'stop locating' && (await page.locator('main table .locate .badge').textContent()) === 'bay lit')
		await button.click()
		await until('and is turned off again', async () => (await button.textContent()) === 'locate' && page.asked.some((v) => v.path.endsWith('/Locate') && v.body.off === true))
		page.removeAllListeners('dialog')
		let asked = ''
		page.on('dialog', (d) => ((asked = d.message()), void d.dismiss()))
		await page.fill('.card input', 'old')
		await page.click('.card button:has-text("retire")')
		await later(200)
		check('retiring asks first', asked.startsWith('Retire this disk?') && !page.asked.some((v) => v.path.endsWith('/Retire')), asked)
	},

	async 'live: a wall outlives its relay and its control plane'() {
		const relay = await relayOf(app)
		let refuses = false
		let tokens = 0
		const page = await app.open({
			...setPages,
			'/shale.SetService/Live': () =>
				refuses
					? refuse('unavailable', 'upstream is gone')
					: { sources: cameras.slice(0, 2).map((c) => ({ sourceId: c.id, ordinal: c.ordinal, whepUrl: `http://relay.test/whep/${c.alias}`, viewToken: `t${++tokens}`, dateExpired: iso(Date.now() + 71 * SECOND) })) },
			'/shale.LaminaService/Timeline': () => ({ sources: [] }),
		})
		await relay.serve(page)
		await page.go(`live/${hexOf(SET)}`)
		const live = async () => (await page.locator('.player .badge-ok', { hasText: /^live$/ }).count()) === 2
		const moving = () => page.evaluate(async () => {
			const at = () => [...document.querySelectorAll('video')].map((v) => v.currentTime)
			const a = at()
			await new Promise((r) => setTimeout(r, 500))

			return at().every((t, i) => t > a[i]) && a.length > 0
		})
		await until('both cameras play', async () => (await live()) && (await moving()), 30_000)
		check('under their names, on the first page opened', (await page.locator('.player b').allTextContents()).join() === 'demo-01 #0,demo-02 #1')

		// The control plane goes: the renewal ten seconds on fails, and what plays plays.
		refuses = true
		await until('a renewal that fails is said', async () => /Not updated since .*upstream is gone/.test(await page.locator('main').innerText()), 20_000)
		check('and the cameras play on', (await live()) && (await moving()))
		await page.shot('live-not-renewed')
		refuses = false

		// The relay restarts: its sessions are gone, and it refuses for a while.
		relay.up = false
		await relay.drop()
		await until('a relay that went away is said, and tried again', async () => /trying again in/.test(await page.locator('.player').first().innerText()), 30_000)
		await page.shot('live-relay-gone')
		relay.refuse = 401
		relay.up = true
		const before = tokens
		await until('a token the relay refuses is asked for anew', async () => tokens > before + 1, 40_000)
		relay.refuse = undefined
		await until('and both cameras play again', async () => (await live()) && (await moving()), 60_000)

		// The Playback page's own live: the element there does not play by itself.
		await page.go(`playback/${hexOf(SET)}/${hexOf(cameras[0].id)}`)
		await page.locator('button:has-text("Live"):enabled').click()
		await until('playback: live plays', async () => (await page.locator('.deck .badge-ok').textContent()) === 'live' && (await moving()), 30_000)
		const button = page.locator('.controls button').nth(1)
		check('playback: and the button pauses it', (await button.getAttribute('title')) === 'pause')
		await button.click()
		await until('playback: which it then does', async () => (await button.getAttribute('title')) === 'play' && (await page.evaluate(() => document.querySelector('video').paused)))
		await relay.close()
	},
}

/**
 * relayOf is a relay another page of the browser plays: each offer is
 * answered with a moving picture, over a connection of its own.
 */
async function relayOf(app) {
	const context = await app.browser.newContext()
	const at = await context.newPage()
	await at.evaluate(() => {
		window.peers = []
		const c = document.createElement('canvas')
		c.width = 320
		c.height = 180
		const g = c.getContext('2d')
		let n = 0
		setInterval(() => {
			g.fillStyle = `hsl(${n++ % 360} 80% 50%)`
			g.fillRect(0, 0, 320, 180)
		}, 50)
		const stream = c.captureStream(20)
		window.answer = async (sdp) => {
			const pc = new RTCPeerConnection()
			window.peers.push(pc)
			pc.addTrack(stream.getVideoTracks()[0], stream)
			await pc.setRemoteDescription({ type: 'offer', sdp })
			await pc.setLocalDescription(await pc.createAnswer())
			await new Promise((r) => (pc.iceGatheringState === 'complete' ? r() : (pc.onicegatheringstatechange = () => pc.iceGatheringState === 'complete' && r())))

			return pc.localDescription.sdp
		}
	})
	const relay = {
		up: true,
		refuse: undefined,
		drop: () => at.evaluate(() => window.peers.splice(0).forEach((p) => p.close())),
		close: () => context.close(),
		serve: (page) =>
			page.route('http://relay.test/**', async (route) => {
				const cors = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'authorization, content-type', 'Access-Control-Allow-Methods': '*', 'Access-Control-Expose-Headers': 'Location' }
				const method = route.request().method()
				if (!relay.up) return route.abort('connectionrefused')
				if (method === 'OPTIONS' || method === 'DELETE') return route.fulfill({ status: 204, headers: cors })
				if (relay.refuse !== undefined) return route.fulfill({ status: relay.refuse, headers: cors, body: 'token: expired' })
				if (method === 'PATCH') return route.fulfill({ status: 204, headers: cors })

				return route.fulfill({ status: 201, headers: { ...cors, Location: `/whep/session/${Math.random()}` }, body: await at.evaluate((s) => window.answer(s), route.request().postData()) })
			}),
	}

	return relay
}

for (const [name, f] of Object.entries(tests)) {
	if (only !== undefined && !name.includes(only)) continue
	console.log(`\n${name}`)
	try {
		await f()
	} catch (err) {
		check(name, false, String(err.stack ?? err).slice(0, 600))
	}
	for (const c of app.browser.contexts()) await c.close()
}
await app.close()
console.log(failures() === 0 ? '\nall passed' : `\n${failures()} failed`)
process.exit(failures() === 0 ? 0 : 1)
