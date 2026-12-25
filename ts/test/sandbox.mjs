// test/sandbox.mjs: the console against the sandbox in headless Chromium,
// every page drawn and a host adopted on the way, with a screenshot of each
// under test/shots/. It fails unless the sandbox records: its control plane has
// one connection to its database, and a producer that cannot negotiate over
// it leaves every camera without a segment. Needs `npm run sandbox:build`; it
// serves the page itself unless BASE names a server.
import { chromium } from 'playwright'
import { mkdirSync } from 'node:fs'
import { createServer } from 'vite'

const OUT = process.env.OUT ?? 'test/shots'
const vite = process.env.BASE === undefined ? await createServer({ server: { port: 0, host: '127.0.0.1' }, logLevel: 'error' }) : undefined
await vite?.listen()
const BASE = process.env.BASE ?? `http://127.0.0.1:${vite.httpServer.address().port}/?sandbox`
mkdirSync(OUT, { recursive: true })

const browser = await chromium.launch(process.env.CHROMIUM_EXECUTABLE ? { executablePath: process.env.CHROMIUM_EXECUTABLE } : {})
const page = await browser.newPage({ viewport: { width: 1280, height: 900 } })
const logs = []
page.on('console', (m) => {
	const t = `[${m.type()}] ${m.text()}`
	logs.push(t)
	if (m.type() === 'error' || m.type() === 'warning') console.log(t.slice(0, 300))
})
page.on('pageerror', (e) => console.log('[pageerror]', String(e).slice(0, 300)))

const t0 = Date.now()
await page.goto(BASE + '#/cameras')
await page.waitForSelector('form.sign-in', { timeout: 240_000 })
console.log(`sandbox up after ${((Date.now() - t0) / 1000).toFixed(1)} s`)

async function signIn(tenant, alias) {
	await page.fill('form.sign-in input[autocomplete=organization]', tenant)
	await page.fill('form.sign-in input[autocomplete=username]', alias)
	await page.click('form.sign-in button[type=submit]')
}

// Cameras, as the tenant's admin.
await signIn('acme', 'admin')
await page.waitForSelector('.cards .card', { timeout: 60_000 })
const records = await page
	.locator('.cards .badge-ok', { hasText: /^recording$/ })
	.first()
	.waitFor({ timeout: 90_000 })
	.then(() => true, () => false)
console.log(records ? 'ok   a camera of the sandbox records' : 'FAIL no camera of the sandbox records')
await page.screenshot({ path: `${OUT}/cameras.png`, fullPage: true })

// Hosts: the tenant half draws at once; the cluster half asks to sign in.
await page.goto(BASE + '#/hosts')
await page.waitForSelector('form.sign-in', { timeout: 30_000 })
await signIn('cluster', 'ops')
await page.waitForSelector('table', { timeout: 30_000 })
await page.waitForTimeout(3000)
await page.screenshot({ path: `${OUT}/hosts.png`, fullPage: true })

// Adopt the pending node from the page.
const adopt = page.locator('tr', { hasText: 'jack' }).locator('button', { hasText: 'adopt' })
if (await adopt.count()) {
	await adopt.first().click()
	await page.waitForTimeout(8000)
	await page.screenshot({ path: `${OUT}/hosts-adopted.png`, fullPage: true })
}

await page.goto(BASE + '#/devices')
await page.waitForSelector('table, .card', { timeout: 30_000 })
await page.waitForTimeout(2000)
await page.screenshot({ path: `${OUT}/devices.png`, fullPage: true })

await page.goto(BASE + '#/segments')
await page.click('a[href*="#/segments/"]')
const stored = await page
	.locator('main table:not(.strips) tbody tr')
	.first()
	.waitFor({ timeout: 60_000 })
	.then(() => true, () => false)
console.log(stored ? 'ok   and its segments are listed' : 'FAIL no segment of the sandbox is listed')
await page.waitForTimeout(2000)
await page.screenshot({ path: `${OUT}/segments.png`, fullPage: true })

await page.goto(BASE + '#/live')
await page.click('a[href*="#/live/"]')
await page.waitForSelector('.player', { timeout: 30_000 })
await page.waitForTimeout(4000)
await page.screenshot({ path: `${OUT}/live.png`, fullPage: true })

console.log('errors:', logs.filter((l) => l.startsWith('[error]')).length)
await browser.close()
await vite?.close()
process.exit(records && stored ? 0 : 1)
