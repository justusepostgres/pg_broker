// src/landing/ -> public/index.html. One HTML file carries the whole first screen: text, fonts, CSS and the renderer.
// The fonts for everything below it are the files in public/fonts/, shared with the documentation.
import { build, transform } from 'esbuild';
import fs from 'node:fs';
import path from 'node:path';

process.chdir(path.join(import.meta.dirname, '..'));
const read = (f) => fs.readFileSync(path.join('src/landing', f), 'utf8');
const font = (f) => fs.readFileSync(`src/landing/fonts/${f}.woff2`).toString('base64');
const site = (process.env.SITE_URL || 'https://justusepostgres.github.io').replace(/\/+$/, '');
const url = site + (process.env.BASE_PATH ?? '/pg_broker').replace(/\/+$/, '');

// Shaders: comments and spare white space go.
const glsl = {
  name: 'glsl',
  setup(b) {
    b.onLoad({ filter: /gl\.js$/ }, (a) => ({
      contents: fs.readFileSync(a.path, 'utf8').replace(/= (?:IN \+ )?`[\s\S]*?`/g, (s) =>
        s.replace(/\/\/.*$/gm, '').replace(/\s+/g, ' ').replace(/ ?([{}();,=+\-*/<>?:]) ?/g, '$1')),
    }));
  },
};
const js = async (f) => {
  const out = await build({
    entryPoints: [`src/landing/${f}`], bundle: true, minify: true, format: 'iife', target: 'es2022',
    write: false, plugins: [glsl], define: { __BASE__: '0.35' },
  });
  return out.outputFiles[0].text.trim().replace(/<\/script/g, '<\\/script');
};
const css = async (f) => {
  const text = read(f).replace('{{dark}}', () => read('dark.css')).replace(/{{(\w+)}}/g, (_, n) => font(n));
  return (await transform(text, { loader: 'css', minify: true, target: ['safari16', 'chrome110', 'firefox115'] })).code.trim();
};

// Measured end-to-end p99 in ms, from src/content/docs/docs/benchmarks.md.
const TRIALS = [[1, 148, 188], [2, 96, 206], [4, 127, 220]];
const STEPS = [['0.1.1', 563], ['0.1.2', 60], ['0.1.4', 30], ['0.1.5', 16], ['Kafka 3.6.1', 10]];
const trials = TRIALS.map(([n, us, them]) => `<div><h3>Trial ${n}</h3>
<p class="us" style="--t:${us / 220}"><i></i><span><b>${us}</b> ms pg_broker</span></p>
<p class="them" style="--t:${them / 220}"><i></i><span><b>${them}</b> ms Kafka</span></p></div>`).join('\n');
const steps = STEPS.map(([n, ms]) => `<div${n[0] === 'K' ? ' class="them"' : ''}><dt>${n}</dt><dd><i style="--t:${ms / 563}"></i>${ms} ms</dd></div>`).join('');
const pic = (_, n, alt) => ['day', 'night'].map((t) =>
  `<img class="pic ${t}" src="img/${n}-${t}.webp" alt="${alt}" width="1200" height="840" loading="lazy">`).join('');

const parts = {
  'head.js': read('head.js').trim(), 'lamp.js': read('lamp.js').trim(), 'fonts.js': read('fonts.js').trim(),
  'first.css': await css('first.css'), 'rest.css': await css('rest.css'),
  'first.js': await js('first.js'), 'more.js': await js('more.js'), trials, steps,
};
let page = read('page.html').replace(/{{pic (\d) (.*?)}}/g, pic).replaceAll('{{url}}', url);
for (const [k, v] of Object.entries(parts)) page = page.replace(`{{${k}}}`, () => v);
page = page.replace(/<pre[\s\S]*?<\/pre>|<script[\s\S]*?<\/script>|<style[\s\S]*?<\/style>|>\s+</g,
  (s) => (/^>\s/.test(s) ? (s.includes('\n') ? '><' : '> <') : s));

fs.writeFileSync('public/index.html', page);
fs.copyFileSync('src/landing/icon.svg', 'public/icon.svg');
console.log(`Built public/index.html (${page.length} bytes)`);
