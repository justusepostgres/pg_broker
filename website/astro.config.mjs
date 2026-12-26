import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

const site = (process.env.SITE_URL || 'https://justusepostgres.github.io').replace(/\/+$/, '');
const rawBase = process.env.BASE_PATH ?? '/pg_broker';
const base = rawBase === '' || rawBase === '/' ? '/' : rawBase;
const basePrefix = base === '/' ? '' : base.replace(/\/+$/, '');
const ogImageUrl = `${site}${basePrefix}/brand/pg-broker-social-preview.png`;

export default defineConfig({
  site,
  base,
  integrations: [
    starlight({
      title: 'pg_broker',
      description:
        'What if Kafka lived on PostgreSQL? A PostgreSQL-backed partitioned event log with a stateless Rust Kafka TCP gateway—so you do not need another broker cluster.',
      favicon: '/icon.svg',
      social: [
        {
          icon: 'github',
          label: 'GitHub',
          href: 'https://github.com/justusepostgres/pg_broker',
        },
      ],
      components: { PageTitle: './src/components/DocsTitle.astro' },
      customCss: ['./src/styles/starlight.css'],
      head: [
        {
          tag: 'meta',
          attrs: {
            property: 'og:image',
            content: ogImageUrl,
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'twitter:card',
            content: 'summary_large_image',
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'twitter:image',
            content: ogImageUrl,
          },
        },
        ...['imbue', 'piazzolla'].map((font) => ({
          tag: 'link',
          attrs: {
            rel: 'preload',
            href: `${basePrefix}/fonts/${font}.woff2`,
            as: 'font',
            type: 'font/woff2',
            crossorigin: true,
          },
        })),
      ],
      sidebar: [
        {
          label: 'Getting Started',
          items: [
            { label: 'Overview', slug: 'docs/overview' },
            { label: 'Quick Start', slug: 'docs/quick-start' },
            { label: 'Installation & Deployment', slug: 'docs/installation' },
          ],
        },
        {
          label: 'Guides',
          items: [
            { label: 'Transactional Outbox', slug: 'docs/outbox' },
            { label: 'Architecture & Durability', slug: 'docs/architecture' },
            { label: 'Configuration', slug: 'docs/configuration' },
            { label: 'OpenMessaging Benchmarks', slug: 'docs/benchmarks' },
          ],
        },
        {
          label: 'Reference',
          items: [
            { label: 'Kafka Protocol Compatibility', slug: 'docs/compatibility' },
            { label: 'Operations, Backup & Testing', slug: 'docs/operations' },
          ],
        },
      ],
    }),
  ],
});
