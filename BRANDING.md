# Casita branding

Use the **Rust-orange Root House with the custom lowercase Casita wordmark**
for the docs and future Casita surfaces.

## Logo

The house has softly rounded corners and a transparent Merkle tree with one
circular root and two circular children. The straight branches and the angled
top of the **t** echo the pitch of the roof.

The wordmark reads **casita** in custom charcoal lettering (near-white on dark
backgrounds). Use the outlined SVGs to preserve the letterforms, tree cutouts,
and 18-unit gap between the house and wordmark in the 354 × 120 artwork.

Canonical assets live in `docs/public/brand/`:

- `logo.svg`: primary horizontal logo.
- `logo-dark.svg`: reversed logo for dark backgrounds.
- `logo-mono.svg` and `logo-mono-dark.svg`: single-color horizontal logos.
- `mark.svg` and `mark-dark.svg`: standalone house for light and dark backgrounds.

All variants share the same house outline and tree cutout. The slightly
larger root and thick branches keep the tree legible at 16 px.
`docs/public/favicon.svg` switches Rust-orange shades with the browser theme.

Preserve the SVGs' clear space and intrinsic aspect ratio. Do not crop,
stretch, add shadows, or place them inside another badge. Use the standalone
house when the full wordmark would be too small. The earlier `casita.png`
and uppercase wordmark are not the current identity.

## Color

| Role | Color |
| --- | --- |
| Rust orange, primary logo and filled buttons | `#CE422B` |
| Rust orange on dark backgrounds | `#EF8664` |
| Accessible text accent on white | `#B53724` |
| Charcoal | `#17191E` |
| White | `#FFFFFF` |
| Dark-background logo lettering | `#FBFBFB` |
| Muted light surface | `#F5F6F8` |
| Muted dark surface | `#202228` |

Rust is the brand accent. Blue, green, and amber may distinguish technical
diagram categories or warning/success states, but are not brand substitutes.
Use restrained tint backgrounds, fine borders, and generous space rather
than decorative gradients or glows.

## Typography and voice

Use Manrope for prose and headings and DM Mono for code and small labels,
with system fallbacks. Use bold, closely spaced headings, readable prose,
and compact uppercase section labels. The outlined logo is always vector artwork.

The brand line is **“A home for your objects.”** Explain it concretely:
files, Git objects, IPLD blocks, and custom graphs share verified storage,
synchronization, and garbage collection. Keep pre-release and experimental
capability boundaries explicit. Prefer precise examples to broad promises.

## Implementation

`docs/src/styles/custom.css` owns the shared tokens and reading experience.
`docs/src/styles/landing.css` owns homepage layout. `BrandLogo.astro` handles
theme-aware artwork. Preserve search, mobile navigation, theme switching,
code copying, semantic notices, and reduced-motion support when redesigning.
