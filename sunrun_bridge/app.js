'use strict'

const http = require('http')
const path = require('path')
const fs = require('fs/promises')
const SunRun = require('sunrun-node')

const PORT = 8099
const STATE_PATH = '/data/sunrun-state.json'
const FORECAST_STATE_PATH = '/data/forecast-estimates.json'
const FORECAST_ENTITY_IDS = [
  'sensor.energy_production_today',
  'sensor.energy_production_today_2',
  'sensor.energy_production_today_3',
]
const POLL_MS = Math.max(1, Math.min(24, Number(process.env.POLL_INTERVAL_HOURS || 12))) * 60 * 60 * 1000
const HA_API = 'http://supervisor/core/api'
const HA_TOKEN = process.env.SUPERVISOR_TOKEN

let lastError = null
let lastSuccess = null
let lastBackfill = null
let lastForecastSnapshot = null
let inFlight = false

function client() {
  return new SunRun({ statePath: STATE_PATH, tzOffset: '-05:00' })
}

async function haState(entityId, state, attributes = {}) {
  if (!HA_TOKEN) throw new Error('SUPERVISOR_TOKEN missing; Home Assistant API access is not enabled')
  const response = await fetch(`${HA_API}/states/${entityId}`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${HA_TOKEN}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ state: String(state), attributes }),
  })
  if (!response.ok) throw new Error(`Home Assistant state update failed: ${response.status}`)
}

async function publishSensor(entityId, value, attributes) {
  if (value === null || value === undefined || Number.isNaN(value)) return
  await haState(entityId, value, attributes)
}

function localDay(timestamp) {
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit',
  }).formatToParts(new Date(timestamp))
  const value = type => parts.find(part => part.type === type)?.value
  return `${value('year')}-${value('month')}-${value('day')}`
}

function statisticStart(day) {
  // Noon UTC remains in the named local day in both EST and EDT.
  return `${day}T12:00:00.000Z`
}

async function getForecastHistory() {
  const start = new Date(Date.now() - 15 * 24 * 60 * 60 * 1000).toISOString()
  const query = new URLSearchParams({
    filter_entity_id: FORECAST_ENTITY_IDS.join(','),
    end_time: new Date().toISOString(),
    minimal_response: 'true',
  })
  const response = await fetch(`${HA_API}/history/period/${encodeURIComponent(start)}?${query}`, {
    headers: { Authorization: `Bearer ${HA_TOKEN}` },
  })
  if (!response.ok) throw new Error(`Home Assistant forecast-history read failed: ${response.status}`)
  return response.json()
}

async function readForecastState() {
  try { return JSON.parse(await fs.readFile(FORECAST_STATE_PATH, 'utf8')) } catch { return { estimates: {} } }
}

const forecastMetadata = {
  statistic_id: 'forecast_solar:estimated_energy_total',
  source: 'forecast_solar',
  name: 'Forecast.Solar estimated energy',
  has_sum: true,
  mean_type: 0,
  unit_class: 'energy',
  unit_of_measurement: 'kWh',
}

async function captureForecastSnapshots() {
  const history = await getForecastHistory()
  const today = localDay(new Date().toISOString())
  const byDay = {}
  for (const [index, states] of history.entries()) {
    const entityId = FORECAST_ENTITY_IDS[index]
    if (!entityId) continue
    for (const row of states || []) {
      const timestamp = row.last_updated || row.last_changed
      const value = Number(row.state)
      if (!timestamp || !Number.isFinite(value)) continue
      const day = localDay(timestamp)
      if (day >= today) continue // Do not commit an incomplete daily estimate.
      byDay[day] ??= {}
      const old = byDay[day][entityId]
      if (!old || timestamp > old.timestamp) byDay[day][entityId] = { timestamp, value }
    }
  }
  const state = await readForecastState()
  for (const [day, entries] of Object.entries(byDay)) {
    const values = FORECAST_ENTITY_IDS.map(entityId => entries[entityId]?.value)
    if (values.every(Number.isFinite)) state.estimates[day] = values.reduce((sum, value) => sum + value, 0)
  }
  const days = Object.keys(state.estimates).sort()
  if (!days.length) throw new Error('No completed Forecast.Solar daily estimates are available yet')
  let sum = 0
  const stats = days.map(day => {
    sum += Number(state.estimates[day])
    return { start: statisticStart(day), state: sum, sum }
  })
  for (let index = 0; index < stats.length; index += 365) {
    await homeAssistantWebSocket({
      type: 'recorder/import_statistics', metadata: forecastMetadata, stats: stats.slice(index, index + 365),
    })
  }
  lastForecastSnapshot = { rows: stats.length, first: days[0], last: days.at(-1), completed_at: new Date().toISOString() }
  state.last_snapshot = lastForecastSnapshot
  await fs.writeFile(FORECAST_STATE_PATH, JSON.stringify(state), { mode: 0o600 })
  console.log(`Imported ${stats.length} durable Forecast.Solar daily estimates`)
  return lastForecastSnapshot
}

function homeAssistantWebSocket(message) {
  if (!HA_TOKEN) return Promise.reject(new Error('SUPERVISOR_TOKEN missing; Home Assistant API access is not enabled'))
  return new Promise((resolve, reject) => {
    const socket = new WebSocket('ws://supervisor/core/api/websocket')
    const timeout = setTimeout(() => {
      socket.close()
      reject(new Error('Home Assistant WebSocket import timed out'))
    }, 60000)
    socket.addEventListener('error', () => {
      clearTimeout(timeout)
      reject(new Error('Home Assistant WebSocket connection failed'))
    })
    socket.addEventListener('message', event => {
      let reply
      try { reply = JSON.parse(event.data) } catch { return }
      if (reply.type === 'auth_required') {
        socket.send(JSON.stringify({ type: 'auth', access_token: HA_TOKEN }))
        return
      }
      if (reply.type === 'auth_invalid') {
        clearTimeout(timeout)
        socket.close()
        reject(new Error('Home Assistant rejected the add-on API token'))
        return
      }
      if (reply.type === 'auth_ok') {
        socket.send(JSON.stringify({ id: 1, ...message }))
        return
      }
      if (reply.id === 1) {
        clearTimeout(timeout)
        socket.close()
        if (reply.success) resolve(reply.result)
        else reject(new Error(reply.error?.message || 'Home Assistant statistics import failed'))
      }
    })
  })
}

function historyRows(raw) {
  const rows = Object.values(raw || {})
    .filter(row => row?.timestamp && Number.isFinite(Number(row.cumulativeKwh)))
    .sort((a, b) => new Date(a.timestamp) - new Date(b.timestamp))
  if (!rows.length) throw new Error('Sunrun returned no historical production rows')
  const firstCumulative = Number(rows[0].cumulativeKwh)
  return rows.map(row => ({
    start: new Date(row.timestamp).toISOString(),
    state: Number(row.cumulativeKwh),
    sum: Math.max(0, Number(row.cumulativeKwh) - firstCumulative),
  }))
}

const historicalMetadata = {
  statistic_id: 'sunrun:solar_energy_total',
  // For external statistics, Home Assistant requires source to match the
  // statistic-id prefix exactly ("sunrun" in sunrun:solar_energy_total).
  source: 'sunrun',
  name: 'Sunrun solar energy total',
  has_sum: true,
  mean_type: 0,
  unit_class: 'energy',
  unit_of_measurement: 'kWh',
}

async function importHistory() {
  const sunrun = client()
  if (!sunrun.isAuthorized()) throw new Error('Sunrun authorization is required before importing history')
  const stats = historyRows(await sunrun.getCumulativeProduction())
  const chunkSize = 365
  for (let index = 0; index < stats.length; index += chunkSize) {
    await homeAssistantWebSocket({
      type: 'recorder/import_statistics',
      metadata: historicalMetadata,
      stats: stats.slice(index, index + chunkSize),
    })
  }
  lastBackfill = { rows: stats.length, first: stats[0].start, last: stats.at(-1).start, completed_at: new Date().toISOString() }
  console.log(`Imported ${stats.length} daily Sunrun production statistics`)
  return lastBackfill
}

const energyTotal = (name, label) => ({
  friendly_name: label,
  unit_of_measurement: 'kWh',
  device_class: 'energy',
  state_class: 'total',
  icon: 'mdi:solar-power',
})

const energyIncreasing = (name, label) => ({
  friendly_name: label,
  unit_of_measurement: 'kWh',
  device_class: 'energy',
  state_class: 'total_increasing',
  icon: 'mdi:solar-power',
})

async function publish() {
  if (inFlight) return
  inFlight = true
  try {
    const sunrun = client()
    if (!sunrun.isAuthorized()) {
      await haState('sensor.sunrun_bridge_status', 'authentication_required', {
        friendly_name: 'Sunrun Bridge status', icon: 'mdi:account-key-outline',
      })
      return
    }

    const [production, energy] = await Promise.all([
      sunrun.getProductionSummary(),
      sunrun.getEnergySummary(),
    ])
    if (!production) throw new Error('Sunrun returned no production data')

    await Promise.all([
      publishSensor('sensor.sunrun_solar_energy_today', production.todayKwh, energyTotal('', 'Sunrun solar energy today')),
      publishSensor('sensor.sunrun_solar_energy_yesterday', production.yesterdayKwh, energyTotal('', 'Sunrun solar energy yesterday')),
      publishSensor('sensor.sunrun_solar_energy_last_30_days', production.last30Kwh, energyTotal('', 'Sunrun solar energy last 30 days')),
      publishSensor('sensor.sunrun_solar_energy_total', production.allTimeKwh, energyIncreasing('', 'Sunrun solar energy total')),
      haState('sensor.sunrun_last_updated', production.asOf || new Date().toISOString(), {
        friendly_name: 'Sunrun data as of', device_class: 'timestamp', icon: 'mdi:clock-check-outline',
      }),
    ])

    if (energy?.today) {
      await Promise.all([
        publishSensor('sensor.sunrun_grid_import_today', energy.today.gridImportKwh, energyTotal('', 'Sunrun grid import today')),
        publishSensor('sensor.sunrun_grid_export_today', energy.today.gridExportKwh, energyTotal('', 'Sunrun grid export today')),
        publishSensor('sensor.sunrun_self_consumption_today', energy.today.selfConsumptionKwh, energyTotal('', 'Sunrun self consumption today')),
      ])
    }

    lastError = null
    lastSuccess = new Date().toISOString()
    await haState('sensor.sunrun_bridge_status', 'connected', {
      friendly_name: 'Sunrun Bridge status', icon: 'mdi:check-circle-outline', last_success: lastSuccess,
    })
    console.log(`Sunrun data published; source timestamp ${production.asOf || 'unknown'}`)
  } catch (error) {
    lastError = error.message
    console.error(`Sunrun update failed: ${lastError}`)
    try {
      await haState('sensor.sunrun_bridge_status', 'error', {
        friendly_name: 'Sunrun Bridge status', icon: 'mdi:alert-circle-outline', last_error: lastError,
      })
    } catch (stateError) {
      console.error(`Could not report bridge status: ${stateError.message}`)
    }
  } finally {
    inFlight = false
  }
}

function json(response, status, body) {
  response.writeHead(status, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' })
  response.end(JSON.stringify(body))
}

function page(response) {
  response.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' })
  response.end(`<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>Sunrun Bridge</title><style>body{font-family:system-ui,sans-serif;max-width:42rem;margin:2rem auto;padding:0 1rem;line-height:1.45}label,input,button{display:block;width:100%;box-sizing:border-box;margin:.55rem 0}input,button{padding:.65rem;font-size:1rem}button{cursor:pointer}.note{color:#555}.status{white-space:pre-wrap;padding:.75rem;background:#f4f4f4;border-radius:.4rem}</style></head><body><h1>Sunrun Bridge</h1><p class="note">This unofficial bridge imports delayed Sunrun cloud data. It does not provide live inverter power.</p><div id="status" class="status">Loading…</div><h2>One-time sign-in</h2><form id="request"><label>Sunrun phone number<input name="phone" type="tel" autocomplete="tel" placeholder="+13025551212" required></label><button>Send text code</button></form><form id="verify"><label>Text code<input name="code" inputmode="numeric" autocomplete="one-time-code" required></label><button>Verify and connect</button></form><h2>Historical production</h2><p class="note">Imports daily Sunrun history as a separate long-term statistic for the Energy dashboard.</p><button id="backfill">Import full Sunrun history</button><script>const status=document.querySelector('#status');async function refresh(){const r=await fetch('api/status');status.textContent=JSON.stringify(await r.json(),null,2)}async function submit(e,url){e.preventDefault();const data=Object.fromEntries(new FormData(e.target));const r=await fetch(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)});const out=await r.json();if(!r.ok)alert(out.error||'Request failed');else alert(out.message);await refresh()}document.querySelector('#request').onsubmit=e=>submit(e,'api/auth/request');document.querySelector('#verify').onsubmit=e=>submit(e,'api/auth/verify');document.querySelector('#backfill').onclick=async()=>{if(!confirm('Import all available daily Sunrun history into Home Assistant?'))return;const r=await fetch('api/history/import',{method:'POST'});const out=await r.json();if(!r.ok)alert(out.error||'Import failed');else alert('Imported '+out.rows+' daily records.');await refresh()};refresh()</script></body></html>`)
}

function readBody(request) {
  return new Promise((resolve, reject) => {
    let body = ''
    request.on('data', chunk => { body += chunk; if (body.length > 4096) request.destroy() })
    request.on('end', () => { try { resolve(JSON.parse(body || '{}')) } catch { reject(new Error('Invalid JSON')) } })
    request.on('error', reject)
  })
}

const server = http.createServer(async (request, response) => {
  const method = request.method || 'GET'
  const url = new URL(request.url || '/', 'http://localhost')
  try {
    if (method === 'GET' && (url.pathname === '/' || url.pathname === '')) return page(response)
    if (method === 'GET' && url.pathname === '/api/status') {
      const sunrun = client()
      return json(response, 200, { authorized: sunrun.isAuthorized(), last_success: lastSuccess, last_error: lastError, last_backfill: lastBackfill, last_forecast_snapshot: lastForecastSnapshot, poll_interval_hours: POLL_MS / 3600000 })
    }
    if (method === 'GET' && url.pathname === '/api/history/preview') {
      const sunrun = client()
      if (!sunrun.isAuthorized()) return json(response, 401, { error: 'Sunrun authorization is required' })
      const stats = historyRows(await sunrun.getCumulativeProduction())
      return json(response, 200, { rows: stats.length, first: stats[0], last: stats.at(-1) })
    }
    if (method === 'POST' && url.pathname === '/api/history/import') {
      return json(response, 200, await importHistory())
    }
    if (method === 'POST' && url.pathname === '/api/forecast/import') {
      return json(response, 200, await captureForecastSnapshots())
    }
    if (method === 'POST' && url.pathname === '/api/auth/request') {
      const { phone } = await readBody(request)
      if (typeof phone !== 'string' || !/^\+[1-9]\d{7,14}$/.test(phone)) return json(response, 400, { error: 'Use E.164 format, e.g. +13025551212' })
      const sent = await client().requestPasswordless(phone)
      return json(response, sent ? 200 : 502, { message: sent ? 'Text code sent. Enter it below.' : 'Sunrun did not accept the request.' })
    }
    if (method === 'POST' && url.pathname === '/api/auth/verify') {
      const { code } = await readBody(request)
      if (typeof code !== 'string' || !/^\d{4,10}$/.test(code)) return json(response, 400, { error: 'Enter the numeric text code.' })
      await client().verifyCode(code)
      await publish()
      return json(response, 200, { message: 'Sunrun authorized. Initial update started.' })
    }
    return json(response, 404, { error: 'Not found' })
  } catch (error) {
    console.error(`HTTP request failed: ${error.message}`)
    return json(response, 502, { error: 'Sunrun request failed. Check the code or try again.' })
  }
})

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Sunrun Bridge listening on port ${PORT}; polling every ${POLL_MS / 3600000} hours`)
  publish()
  setInterval(publish, POLL_MS)
  // Persist one completed-day total after raw Forecast.Solar state history settles.
  setTimeout(() => captureForecastSnapshots().catch(error => console.error(`Forecast snapshot failed: ${error.message}`)), 15000)
  setInterval(() => captureForecastSnapshots().catch(error => console.error(`Forecast snapshot failed: ${error.message}`)), 60 * 60 * 1000)
})
