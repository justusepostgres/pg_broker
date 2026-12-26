// Everything the first screen does not need: the transaction, the gateways, the group, the theme switch, copying.
import { P, COUNT, range } from './model.js'
// After the first picture is on the screen.
requestAnimationFrame(() => setTimeout(() => {
const $ = (s, e = document) => e.querySelector(s), $$ = (s, e = document) => [...e.querySelectorAll(s)], root = document.documentElement, scene = window.scene
const wait = ms => new Promise(r => setTimeout(r, ms))

// A few records arrive, then the log rests until somebody touches it.
if (scene) {
  const some = [4, 1, 3, 0, 5, 2]
  some.forEach((c, i) => setTimeout(() => { if (scrollY < innerHeight * .3) scene.append(c) }, 500 + i * 420))
  let n = 0; $('#glass').addEventListener('pointerdown', () => { if (scrollY < innerHeight * .4) for (const d of [0, 2]) scene.append(some[(n++ + d) % P]) })
}

// One transaction -----------------------------------------------------------
const say = $('#txsay'), ends = $$('#tx button'); let order = 42, rows = 0, events = 0
const count = () => { $('#rows').textContent = rows; $('#events').textContent = events }
async function end(ok) {
  ends.forEach(b => b.setAttribute('aria-disabled', 'true'))
  if (ok) {
    scene?.tx(false, true, true); rows++; count(); say.textContent = 'Both rows are committed. A gateway wakes and calls the relay.'; await wait(800)
    scene?.relay([1, 4, 2, 0, 5, 3][events % P]); events++; count(); say.textContent = 'The relay appended the event to its partition and deleted the outbox row, in one more transaction.'; await wait(1500)
  } else { scene?.tx(false, false, false); say.textContent = 'Neither row exists, and no consumer ever saw an event.'; await wait(1500) }
  scene?.tx(false, false, false); await wait(500)
  order++; $('#order').textContent = order; $('#orderkey').textContent = `'order-${order}'`; scene?.tx(true, true, true)
  ends.forEach(b => b.removeAttribute('aria-disabled'))
}
ends.forEach(b => b.addEventListener('click', () => { if (b.getAttribute('aria-disabled')) return; end(b.id === 'commit') }))

// Gateways ------------------------------------------------------------------
const UP = { 3: 'All three answer as the same broker, number 1, behind one shared address.', 2: 'One stopped. Its clients reconnect to the same address and reach another.', 1: 'One is enough to carry on. Topics, groups and offsets were never in the gateways.' }
$$('[name=g]').forEach(b => b.addEventListener('change', () => { scene?.gateways(+b.value); $('#gsay').textContent = UP[b.value] }))

// The consumer group --------------------------------------------------------
const at = $('#at'); let members = 2, generation = 1
function group() {
  const n = +at.value, own = range(members), left = COUNT.reduce((a, c) => a + Math.max(0, c - n), 0)
  $('#next').textContent = n; $('#lag').textContent = left; $('#gen').textContent = generation; at.setAttribute('aria-valuetext', `Next offset ${n}, ${left} records behind`)
  $('#who').textContent = Array.from({ length: members }, (_, m) => `${'ABC'[m]}  events ${own.flatMap((o, c) => o === m ? [c] : []).join(' ')}`).join('\n')
  scene?.group(members, n)
}
at.addEventListener('input', group)
$$('[name=m]').forEach(b => b.addEventListener('change', () => { members = +b.value; generation++; group() }))
group()

// Names on the stage --------------------------------------------------------
if (scene) {
  const box = $('.labels'), tags = $$('.labels span'), size = tags.map(() => [0, 0]); let was = ''
  const UPY = .8, half = 1.62
  // Step, and the point each name belongs to: right above it, or beside it.
  const spots = {
    tx: [1, () => [-.42, UPY + .17, -.33], 'up'], ev: [1, () => [.52, UPY + .17, -.33], 'up'], log: [1, l => [-.7, -.06, l[P - 1] + .1, 1], 'down'],
    gw: [2, () => [-.3, UPY + .2, 0], 'up'], snap: [2, l => [.86, .36, l[0] - .2, 1], 'up'],
    a: [3, (l, o) => mid(l, o, 0), 'side'], b: [3, (l, o) => mid(l, o, 1), 'side'], c: [3, (l, o) => mid(l, o, 2), 'side'],
  }
  const mid = (l, o, m) => { const z = l.filter((_, c) => o[c] === m); return z.length ? [half + .06, 0, z.reduce((a, b) => a + b) / z.length, 1] : null }
  const measure = () => tags.forEach((e, i) => { size[i] = [e.offsetWidth, e.offsetHeight] })
  scene.name((p, where, lane, m, W) => {
    const now = [1, 2, 3].find(i => Math.abs(p - i) < .24) || 0, state = `${now}/${m}/${W}`
    if (state !== was) { was = state; box.classList.toggle('on', !!now); tags.forEach(e => { const [i] = spots[e.dataset.at]; e.style.display = i === now && !(i === 3 && 'abc'.indexOf(e.dataset.at) >= m) ? '' : 'none' }); if (now) measure() }
    if (!now) return
    const own = range(m)
    tags.forEach((e, i) => { const [step, f, side] = spots[e.dataset.at]; if (step !== now || e.style.display) return
      const q = f(lane, own); if (!q) return
      const [x, y] = where(...q), [w, h] = size[i], X = side === 'side' ? x + 8 : side === 'down' ? x - w : x - w * .2, Y = side === 'side' ? y - h / 2 : side === 'down' ? y + 6 + Math.max(0, 10 - X) * .5 : y - h - 10
      e.style.transform = `translate(${Math.min(W - w - 10, Math.max(10, X)).toFixed(1)}px,${Y.toFixed(1)}px)` })
  })
}

// Light and dark, shared with the documentation ----------------------------
const lamp = $('#lamp'), night = matchMedia('(prefers-color-scheme: dark)'), isDark = () => root.dataset.theme ? root.dataset.theme === 'dark' : night.matches
function light() { const d = isDark(); lamp.textContent = d ? 'Light' : 'Dark'; lamp.setAttribute('aria-label', `Switch to ${d ? 'light' : 'dark'} mode`); $('meta[name=theme-color]').content = d ? '#071310' : '#f7f2ec'; window.scene?.dark(d) }
// Page and log change in the same frame; where the browser can, it dissolves one whole picture into the other.
lamp.addEventListener('click', () => {
  const flip = () => { root.dataset.theme = isDark() ? 'light' : 'dark'; try { localStorage.setItem('starlight-theme', root.dataset.theme) } catch {} light() }
  if (document.startViewTransition && !matchMedia('(prefers-reduced-motion: reduce)').matches) document.startViewTransition(flip); else flip()
})
night.addEventListener('change', light); light()

// Safari shows the root colour below the page and behind its toolbar.
new IntersectionObserver(([e]) => root.classList.toggle('end', e.isIntersecting)).observe($('footer'))

// Copy ----------------------------------------------------------------------
$$('.copy').forEach(b => b.addEventListener('click', async () => {
  const text = $('#' + b.dataset.of).textContent
  let ok = true
  try { await navigator.clipboard.writeText(text) } catch {
    const t = document.createElement('textarea'); t.value = text; t.style.cssText = 'position:fixed;top:0;opacity:0'; t.readOnly = true; document.body.append(t); t.select(); t.setSelectionRange(0, text.length)
    ok = document.execCommand('copy'); t.remove(); b.focus({ preventScroll: true })
  }
  b.textContent = ok ? 'Copied' : 'Select it by hand'; setTimeout(() => { b.textContent = 'Copy' }, 1600)
}))
document.fonts.ready.then(() => scene?.resize())
}))
