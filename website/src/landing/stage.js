import { renderer } from './gl.js'
import { P, SLOTS, SHORT, COUNT, range } from './model.js'

// The log lies along x: six partitions side by side in z, oldest record left, newest right.
const PITCH = .125, LONG = SLOTS * PITCH, HX = .052, HY = .05, HZ = .098, LANE = .25, PER = SLOTS + 2, EXTRA = 10
const TIP = .09, FAR = 9.4, SHADE = .7, LIMIT = .3, NODES = 26
// Above the log: the open transaction (step 1), or the gateways (step 2).
const UP = .8, ROW = [-.42, .4, .06, .2], EVENT = [.52, .17, .06, .17], GATE = [-1.05, -.3, .45], CUT = .86
const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x)), mix = (a, b, t) => a + (b - a) * t, ease = t => t * t * (3 - 2 * t)

// One key per step. twist: turn between the two ends; free: whether a drag may turn it all the way round.
// u, sx, sy: size of one unit and the centre, in px. These are found, see fit().
const TWIST = 0, ROLL = 1, WIDE = 2, TX = 3, GATES = 4, GROUP = 5, YAW = 6, PITCHED = 7, ROUND = 8, FREE = 9, U = 10, SX = 11, SY = 12
const KEYS = [
  [3.5, -.25, 0, 0, 0, 0, .5, .4, .9, 1],
  [0, 0, 0, 1, 0, 0, .55, .42, .8, 0],
  [0, 0, .1, 0, 1, 0, .62, .36, .8, 0],
  [0, 0, .06, 0, 0, 1, .5, .72, .8, 0],
].map(k => Float64Array.from([...k, 100, 0, 0]))
const YAWS = [[.5, .55, .62, .5], [.7, .72, .78, .72]]

export function stage(canvas, wrap, title) {
  const r = renderer(canvas, P * PER + EXTRA)
  if (!r) return null
  const D = r.data, k = new Float64Array(13), vp = new Float32Array(16), view = new Float32Array(9), eye = new Float32Array(3)
  const turn = new Float64Array(NODES), speed = new Float64Array(NODES)
  // Per partition: records appended so far, the same but gliding, its place in z, how fresh its newest record is.
  const total = new Float64Array(P), glide = new Float64Array(P), lane = new Float64Array(P), fresh = new Float64Array(P)
  // Densities of the open transaction, its two rows, and the three gateways: now, and wanted.
  const now = Float64Array.from([1, 1, 1, 1, 1, 1]), want = Float64Array.from(now)
  let members = 2, next = 12, nextNow = 12, flying = -1
  const s = { vp, view, eye, dark: 0, slosh: .026, time: 0, round: 1, x: 0, y: 0, unit: 1, midx: 0, midy: 0, tx: 0, ty: 0, tw: 0, th: 0 }
  let W = 1, Hh = 1, S = 1, scale = 1, cut = [8, 8, 8, 8], p = 0, shown = 0, visible = true, last = 0, raf = 0, slow = 0, hand = 0, tip = 0, tipTo = 0, aim = 0, aimTo = 0, drag = null, touched = false, bounds = [], word = null
  let labels = null

  // Every point a step can reach, whichever way it is dragged, so that no drag carries it over the text.
  function outline(i) {
    const K = KEYS[i], half = LONG / 2 + (i ? .02 : .12), R = LANE * 2.5 * (1 + K[WIDE]) + HZ + K[GROUP] * .42, pts = []
    for (const x of [-half, half]) for (let a = 0; a < 24; a++) for (const z of [-R, R]) { const t = i ? (a / 23 * 2 - 1) * LIMIT : a / 24 * 3.1416; pts.push([x, -z * Math.sin(t), z * Math.cos(t)]) }
    if (K[TX]) for (const x of [-1, 1]) for (const z of [-.33, .33]) pts.push([x, UP + .17, z])
    if (K[GATES]) for (const x of [-1.42, 1]) for (const z of [-.05, .05]) pts.push([x, UP + .22, z])
    let x0 = 9, x1 = -9, y0 = 9, y1 = -9
    for (const e of [-TIP, 0, TIP]) for (const w of [-.1, .1]) { const sp = Math.sin(K[PITCHED] + e), cp = Math.cos(K[PITCHED] + e), sy = Math.sin(K[YAW] + w), cy = Math.cos(K[YAW] + w)
      for (const [x, y, z] of pts) { const d = x * sy + z * cy, g = FAR / (FAR - d * cp - y * sp), X = (x * cy - z * sy) * g, Y = (y * cp - d * sp) * g; x0 = Math.min(x0, X); x1 = Math.max(x1, X); y0 = Math.min(y0, Y); y1 = Math.max(y1, Y) } }
    return { x0, x1, y0, y1 }
  }
  // Largest size at which the outline fits the free box [left, top, right, bottom].
  function fit(i, [l, t, rr, b]) {
    const o = outline(i), u = Math.max(20, Math.min((rr - l) / (o.x1 - o.x0), (b - t) / (o.y1 - o.y0), 260)) * (i ? 1 : 1.16), K = KEYS[i]
    K[U] = u; K[SX] = (l + rr) / 2 - (o.x0 + o.x1) / 2 * u; K[SY] = (t + b) / 2 + (o.y1 + o.y0) / 2 * u
    bounds[i] = { x: Math.max(-o.x0, o.x1) * u, up: o.y1 * u, down: -o.y0 * u, u }
  }
  function key(q) { const i = Math.min(2, Math.floor(q)), t = ease(clamp((q - i - .26) / .48)), a = KEYS[i], b = KEYS[i + 1]; for (let j = 0; j < k.length; j++) k[j] = mix(a[j], b[j], t); k[U] = a[U] * (b[U] / a[U]) ** t }

  // The glass is thick: the newest end is held, and each stretch drags the next along, so a turn runs down the log as a wave.
  function swing(dt) {
    const n = Math.max(1, Math.ceil(dt * 300)), h = dt / n, home = p > .4 && !drag ? 12 : 0
    for (let j = 0; j < n; j++) {
      if (drag) { speed[0] += ((hand - turn[0]) / dt - speed[0]) * .4; turn[0] += (hand - turn[0]) / (n - j) }
      for (let g = drag ? 1 : 0; g < NODES; g++) {
        const up = g ? g - 1 : g, dn = g < NODES - 1 ? g + 1 : g
        speed[g] += h * (1500 * (turn[up] + turn[dn] - 2 * turn[g]) + 30 * (speed[up] + speed[dn] - 2 * speed[g]) - (1.9 + home * .5) * speed[g] - home * turn[g])
      }
      for (let g = drag ? 1 : 0; g < NODES; g++) turn[g] += h * speed[g]
    }
    let m = 0; for (let g = 0; g < NODES; g++) m = Math.max(m, Math.abs(speed[g]), Math.abs(turn[g] - turn[g ? g - 1 : 0]) * 20)
    if (m < .004) { speed.fill(0); if (home && Math.abs(turn[0]) < .003) turn.fill(0); else if (home) return 1; else turn.fill(turn[0]); return 0 }
    return m
  }
  // How far the log is turned at x.
  function angle(x) {
    const f = clamp(.5 - x / LONG) * (NODES - 1), i = Math.min(NODES - 2, Math.floor(f)), t = mix(turn[i], turn[i + 1], f - i)
    return mix(LIMIT * Math.tanh(t / LIMIT), t, k[FREE]) + k[ROLL] + k[TWIST] * x / LONG
  }

  let moved = 0, o = 0
  const to = (a, i, w, f) => { const d = (w - a[i]) * f; a[i] = Math.abs(w - a[i]) < 1e-4 ? w : a[i] + d; if (Math.abs(d) > moved) moved = Math.abs(d) }
  const put = (x, y, z, hx, hy, hz, dens, turned, glow) => { D[o] = x; D[o + 1] = y; D[o + 2] = z; D[o + 3] = 1; D[o + 4] = hx; D[o + 5] = hy; D[o + 6] = hz; D[o + 7] = dens; D[o + 8] = turned; D[o + 9] = glow; o += 10 }
  function lay(dt, snap) {
    moved = 0; o = 0
    const f = t => snap ? 1 : 1 - Math.exp(-dt / t), own = range(members), tx = k[TX], gates = k[GATES], group = k[GROUP]
    for (let i = 0; i < now.length; i++) to(now, i, want[i], f(.14))
    { const d = (next - nextNow) * f(.09); nextNow = Math.abs(next - nextNow) < .002 ? next : nextNow + d; moved = Math.max(moved, Math.abs(d)) }
    for (let c = 0; c < P; c++) {
      to(lane, c, (c - (P - 1) / 2) * LANE * (1 + k[WIDE]) + group * .28 * (own[c] - (members - 1) / 2), f(.1))
      to(glide, c, total[c], f(flying === c && tx > .5 ? .3 : .17)); to(fresh, c, 0, f(.7))
      const top = Math.ceil(glide[c] - 1e-9)
      for (let i = 0; i < PER; i++) {
        const age = glide[c] - (top - i), air = Math.max(0, -age), put0 = LONG / 2 - PITCH / 2 - (SHORT[c] + Math.max(0, age)) * PITCH, at = COUNT[c] - 1 - age
        let x = put0 + air * .3, y = 0, z = lane[c], hx = HX, hy = HY, hz = HZ, dens = air ? 1 - air * air : clamp(COUNT[c] - age)
        let glow = Math.exp(-Math.max(0, age) * .9) * (.22 + fresh[c]) + air
        if (air && flying === c && tx > .5) { const t = ease(air); x = mix(put0, EVENT[0], t); y = UP * t; z = mix(z, 0, t); hx = mix(hx, EVENT[1], t); hy = mix(hy, EVENT[2], t); hz = mix(hz, EVENT[3], t); dens = 1 }
        // The oldest record shrinks away as retention passes it.
        if (!air && dens < 1) { hx *= dens; hy *= dens; hz *= dens; dens = Math.ceil(dens) }
        // Committed after the snapshot was taken: there, but not in this fetch.
        dens *= 1 - .84 * gates * clamp((x - CUT) / .06)
        // Behind the committed offset: processed, and still kept.
        const done = group * clamp(nextNow - at), here = group * Math.max(0, 1 - Math.abs(nextNow - at))
        dens *= 1 - .8 * done; hy *= 1 - .45 * done; y += .15 * here; glow = glow * (1 - group) + here * 1.6
        put(x, y, z, hx, hy, hz, dens, angle(x), glow)
      }
    }
    put(0, UP, 0, .98, .16, .33, now[0] * tx * .16, 0, .1)
    put(ROW[0], UP, 0, ROW[1], ROW[2], ROW[3], now[1] * tx, 0, 0)
    put(EVENT[0], UP, 0, EVENT[1], EVENT[2], EVENT[3], now[2] * tx, 0, .7)
    for (let g = 0; g < 3; g++) { put(GATE[g], UP, 0, .32, .2, .05, gates * mix(.1, 1, now[3 + g]), 0, 0); put(GATE[g], UP / 2 - .07, 0, .014, .25, .014, gates * now[3 + g], 0, 2.5) }
    put(CUT, .06, 0, .01, .3, LANE * 2.5 * 1.1 + .2, gates * .9, angle(CUT), .35)
    return moved / Math.max(dt, .004)
  }

  function camera() {
    const yaw = k[YAW] + aim, pitch = k[PITCHED] + tip, sy = Math.sin(yaw), cy = Math.cos(yaw), sp = Math.sin(pitch), cp = Math.cos(pitch)
    const X = [cy, 0, -sy], Y = [-sp * sy, cp, -sp * cy], Z = [sy * cp, sp, cy * cp], f = k[U] * FAR
    const a = 2 * f / W, b = 2 * f / Hh, near = FAR * .4, far = FAR * 1.8, c = (far + near) / (near - far), d = 2 * far * near / (near - far), mx = k[SX] / W * 2 - 1, my = 1 - k[SY] / Hh * 2
    for (let i = 0; i < 3; i++) { vp[i * 4] = a * X[i] - mx * Z[i]; vp[i * 4 + 1] = b * Y[i] - my * Z[i]; vp[i * 4 + 2] = c * Z[i]; vp[i * 4 + 3] = -Z[i]; view[i * 3] = X[i]; view[i * 3 + 1] = Y[i]; view[i * 3 + 2] = Z[i]; eye[i] = Z[i] * FAR }
    vp[12] = mx * FAR; vp[13] = my * FAR; vp[14] = d - c * FAR; vp[15] = FAR
  }
  // Where a point of the scene is on the page; `on` says it turns with the log.
  function where(x, y0, z0, on) {
    const t = on ? angle(x) : 0, y = y0 * Math.cos(t) - z0 * Math.sin(t), z = y0 * Math.sin(t) + z0 * Math.cos(t), w = vp[3] * x + vp[7] * y + vp[11] * z + vp[15]
    return [((vp[0] * x + vp[4] * y + vp[8] * z + vp[12]) / w + 1) / 2 * W, (1 - (vp[1] * x + vp[5] * y + vp[9] * z + vp[13]) / w) / 2 * Hh]
  }

  function paint() {
    camera()
    const u = k[U] * S; s.unit = u; s.midx = k[SX] * S; s.midy = (Hh - k[SY]) * S; s.round = k[ROUND]
    s.x = Math.round(s.midx - cut[0] / 2); s.y = Math.round(s.midy - cut[2])
    // The title is page text. Where the log lies over it the glass shows it bent, so it needs to know where it is.
    const up = scrollY - top0; s.tw = word && word.y - up + word.h > 0 && up < Hh ? word.w * S : 0
    if (s.tw) { s.tx = word.x * S; s.th = word.h * S; s.ty = (Hh - (word.y - up) - word.h) * S }
    r.draw(s); labels && labels(shown, where, lane, members, W)
  }
  let top0 = 0
  function frame(t) {
    raf = 0
    if (!visible || document.hidden) { last = 0; return }
    const gap = last ? t - last : 16, dt = Math.min(.04, gap / 1000); last = t
    // Too slow for this device: draw fewer pixels.
    if (gap > 24 && gap < 60) slow++; else slow = Math.max(0, slow - .5)
    if (slow > 14 && scale > .5) { scale *= .8; slow = 0; resize(true) }
    if (!touched) shown = p
    shown += (p - shown) * (1 - Math.exp(-dt / .085)); if (Math.abs(p - shown) < .0004) shown = p
    aim += (aimTo - aim) * (1 - Math.exp(-dt / .25)); if (p > .4 && !drag) tipTo *= Math.exp(-dt / .8); tip += (tipTo - tip) * (1 - Math.exp(-dt / .09))
    key(shown); const w = swing(dt), m = lay(dt, false)
    const sl = clamp(m * .006 + w * .02, .026, .08); s.slosh += (sl - s.slosh) * (1 - Math.exp(-dt / .5)); s.time += dt * clamp(s.slosh * 30, 0, 2)
    paint()
    if (m > .003 || w || shown !== p || Math.abs(aimTo - aim) > .0005 || Math.abs(tipTo - tip) > .0005 || s.slosh > .0272) wake(); else last = 0
  }
  const wake = () => { if (!raf) raf = requestAnimationFrame(frame) }

  // The free boxes come from the text itself: beside it when wide, above it when tall.
  function measure() {
    const o = wrap.getBoundingClientRect(), w = title.getBoundingClientRect(), tall = W < 900 && W / Hh < .95
    const st = wrap.parentElement.getBoundingClientRect(); top0 = st.top + scrollY
    word = { x: w.left - o.left, y: w.top - st.top, w: w.width, h: w.height, px: parseFloat(getComputedStyle(title).fontSize) }
    const base = word.y + word.h * .5 + word.px * BASE, lift = word.px * .3, side = Math.max(12, (W - 1320) / 2)
    KEYS.forEach((K, i) => { K[YAW] = YAWS[+tall][i] })
    wrap.querySelectorAll('.say').forEach((e, i) => {
      if (i > 3) return
      const q = e.getBoundingClientRect(), t = q.top - o.top, right = q.right - o.left, head = i ? 64 : 14, edge = i === 3 ? tall ? 40 : 96 : 14
      if (tall) fit(i, i ? [14, head, W - edge, t - 22] : [10, word.y + word.px * .9, W - 10, t - 6])
      else { const l = right + Math.min(40, W * .03), under = word.x + word.w > l + 40; fit(i, i ? [l, Math.max(head, Hh * .1), W - Math.max(edge, side), Hh * .93] : [l - (under ? W * .05 : 0), under ? base - lift : 48, W - side, Hh - 12]) }
    })
    for (let i = 0; i < 4; i++) if (!bounds[i]) { KEYS[i].set(KEYS[0].subarray(U), U); bounds[i] = bounds[0] }
  }
  function words() {
    const c = document.createElement('canvas'), x = c.getContext('2d', { alpha: false }); c.width = Math.ceil(word.w * S); c.height = Math.ceil(word.h * S); x.scale(c.width / word.w, c.height / word.h)
    const cs = getComputedStyle(title); x.font = `${cs.fontWeight} ${cs.fontSize} ${cs.fontFamily}`; x.fontKerning = 'normal'; x.fillStyle = '#fff'; x.fillText(title.textContent, 0, word.h * .5 + word.px * BASE); r.words(c)
  }
  // Two parts, so that the later steps arriving (or their fonts) never touch what the first screen shows.
  let old = '', rest = ''
  // Buffers for the largest step: width, above the axis, below it, and how far a shadow reaches.
  const by8 = v => Math.ceil(v * S / 8) * 8, most = f => Math.max(...bounds.map(f))
  const room = () => [by8(2 * most(b => b.x) + 6), by8(most(b => b.up) + 3), by8(most(b => b.down) + 3), by8(SHADE * most(b => b.u))]
  function alloc() { cut = room(); r.size(Math.round(W * S), Math.round(Hh * S), cut[0], cut[1] + cut[2], cut[3]) }
  const later = window.requestIdleCallback || (f => setTimeout(f, 200))
  function resize(force) {
    const w = wrap.clientWidth, h = wrap.clientHeight, dpr = devicePixelRatio || 1; if (!w || !h) return
    W = w; Hh = h; measure()
    const sum = (...K) => K.flatMap(q => [q[U], q[SX], q[SY]]).map(v => v.toFixed(1)).join(), top = [w, h, dpr, scale, word.x, word.y, word.w, sum(KEYS[0])].join(), low = sum(KEYS[1], KEYS[2], KEYS[3])
    if (top !== old || force === true) {
      old = top; rest = low
      // Four samples a pixel do the edges, so two pixels per CSS pixel are plenty; a 1x screen gets 1.5.
      S = clamp(dpr, 1.5, 2) * scale
      alloc(); words()
    } else if (low !== rest) { rest = low; if (shown === 0) { later(() => { if (room().join() !== cut.join()) { alloc(); paint() } }, { timeout: 900 }); return } alloc() } else return
    key(shown); if (!touched) lay(0, true); paint()
  }

  const first = () => { touched = true }
  const append = c => { total[c]++; fresh[c] = 1; wake() }
  canvas.addEventListener('pointerdown', e => { if (e.button) return; first(); drag = { x: e.clientX, y: e.clientY }; hand = turn[0]; canvas.setPointerCapture(e.pointerId); wake() })
  canvas.addEventListener('pointermove', e => {
    if (!drag) { if (e.pointerType === 'mouse') { aimTo = (e.clientX / innerWidth - .5) * .2; wake() } return }
    const q = 5 / Math.max(W, 700); hand += (e.clientX - drag.x) * q; if (e.pointerType === 'mouse') tipTo = clamp(tipTo + (e.clientY - drag.y) * q * .5, -TIP, TIP); drag.x = e.clientX; drag.y = e.clientY; wake()
  })
  const up = () => { drag = null; speed[0] = clamp(speed[0], -14, 14); wake() }
  canvas.addEventListener('pointerup', up); canvas.addEventListener('pointercancel', up)
  for (const t of ['wheel', 'touchstart', 'keydown', 'pointerdown']) addEventListener(t, first, { passive: true, once: true, capture: true })
  new IntersectionObserver(([e]) => { visible = e.isIntersecting; last = 0; if (visible) wake() }).observe(wrap)
  document.addEventListener('visibilitychange', () => { last = 0; if (!document.hidden) wake() })
  new ResizeObserver(() => resize()).observe(wrap)
  canvas.addEventListener('webglcontextlost', e => { e.preventDefault(); visible = false; wrap.dispatchEvent(new Event('lost')) })
  return {
    resize, wake, busy: () => !!raf, moved: first, append,
    dark(on) { s.dark = +on; if (old) paint() }, to(q) { p = q; if (!touched && Math.abs(q - shown) > 0) shown = q; wake() },
    name(f) { labels = f; if (old) paint() },
    // The transaction: is it open, and are its two rows there? Gone at once when the event leaves for the log.
    tx(open, row, event) { want[0] = +open; want[1] = +row; want[2] = +event; wake() },
    relay(c) { now[2] = want[2] = 0; flying = c; append(c) },
    gateways(n) { for (let g = 0; g < 3; g++) want[3 + g] = +(g < n); wake() },
    group(m, n) { members = m; next = n; wake() },
  }
}
// Imbue: distance of the baseline below the middle of its line, in em.
const BASE = __BASE__
