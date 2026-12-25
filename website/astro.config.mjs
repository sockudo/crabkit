// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

export default defineConfig({
  site: 'https://crabkit.sockudo.io',
  trailingSlash: 'ignore',
  integrations: [
    starlight({
      title: 'crabkit',
      description:
        'A drop-in, LiveKit-compatible WebRTC SFU rewritten in Rust: thread-per-core on Tokio, sans-IO WebRTC, works with the official LiveKit SDKs.',
      logo: { src: './src/assets/mark.svg', alt: 'crabkit' },
      favicon: '/favicon.svg',
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/sockudo/crabkit' }],
      editLink: { baseUrl: 'https://github.com/sockudo/crabkit/edit/main/website/' },
      lastUpdated: false,
      customCss: [
        '@fontsource-variable/bricolage-grotesque/opsz.css',
        '@fontsource-variable/jetbrains-mono',
        './src/styles/tokens.css',
        './src/styles/starlight.css',
      ],
      head: [
        { tag: 'meta', attrs: { property: 'og:image', content: 'https://crabkit.sockudo.io/og.png' } },
        { tag: 'meta', attrs: { name: 'twitter:card', content: 'summary_large_image' } },
      ],
      expressiveCode: {
        themes: ['github-dark-default', 'github-light-default'],
        styleOverrides: { borderRadius: '10px', codeFontFamily: "'JetBrains Mono Variable', ui-monospace, monospace" },
      },
      sidebar: [
        {
          label: 'Start here',
          items: [
            { label: 'Introduction', slug: 'docs' },
            { label: 'Quick start', slug: 'docs/quick-start' },
            { label: 'Installation', slug: 'docs/installation' },
            { label: 'Migrating from livekit-server', slug: 'docs/migrating' },
          ],
        },
        {
          label: 'Concepts',
          items: [
            { label: 'What the rewrite changes', slug: 'docs/rewrite' },
            { label: 'Architecture', slug: 'docs/architecture' },
          ],
        },
        {
          label: 'Guides',
          items: [
            { label: 'Configuration', slug: 'docs/configuration' },
            { label: 'Running in production', slug: 'docs/production' },
            { label: 'Clustering', slug: 'docs/clustering' },
            { label: 'Networking and TURN', slug: 'docs/networking' },
            { label: 'Move and forward participants', slug: 'docs/move-forward' },
            { label: 'Agents, egress, ingress, SIP', slug: 'docs/ecosystem' },
            { label: 'WHIP', slug: 'docs/whip' },
            { label: 'Observability', slug: 'docs/observability' },
          ],
        },
        {
          label: 'Reference',
          items: [
            { label: 'Benchmarks', slug: 'docs/benchmarks' },
            { label: 'Feature support', slug: 'docs/features' },
            { label: 'Compatibility and testing', slug: 'docs/compatibility' },
            { label: 'Known differences', slug: 'docs/differences' },
            { label: 'CLI', slug: 'docs/cli' },
            { label: 'Release notes', slug: 'docs/releases' },
          ],
        },
      ],
    }),
  ],
});
