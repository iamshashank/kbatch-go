#!/usr/bin/env bash
# Usage: coverage-badge.sh <percent e.g. 74.82> <out.svg>
# Writes a self-contained shields-style flat SVG (no external services, works in private repos).
set -euo pipefail
pct="${1:?percent required}"
out="${2:?output path required}"

val=$(awk -v p="$pct" 'BEGIN { printf "%.1f%%", p }')
color=$(awk -v p="$pct" 'BEGIN {
  if (p >= 90) c="#4c1"; else if (p >= 80) c="#97ca00"; else if (p >= 70) c="#a4a61d";
  else if (p >= 60) c="#dfb317"; else if (p >= 40) c="#fe7d37"; else c="#e05d44";
  print c }')

label="coverage"
lw=62
vw=$(( ${#val} * 7 + 10 ))
tw=$(( lw + vw ))
lx=$(( lw * 5 ))
vx=$(( lw * 10 + vw * 5 ))

cat > "$out" <<SVG
<svg xmlns="http://www.w3.org/2000/svg" width="${tw}" height="20" role="img" aria-label="${label}: ${val}">
  <title>${label}: ${val}</title>
  <linearGradient id="s" x2="0" y2="100%"><stop offset="0" stop-color="#bbb" stop-opacity=".1"/><stop offset="1" stop-opacity=".1"/></linearGradient>
  <clipPath id="r"><rect width="${tw}" height="20" rx="3" fill="#fff"/></clipPath>
  <g clip-path="url(#r)">
    <rect width="${lw}" height="20" fill="#555"/>
    <rect x="${lw}" width="${vw}" height="20" fill="${color}"/>
    <rect width="${tw}" height="20" fill="url(#s)"/>
  </g>
  <g fill="#fff" text-anchor="middle" font-family="Verdana,Geneva,DejaVu Sans,sans-serif" text-rendering="geometricPrecision" font-size="110">
    <text x="${lx}" y="140" transform="scale(.1)" textLength="$(( (lw - 10) * 10 ))">${label}</text>
    <text x="${vx}" y="140" transform="scale(.1)" textLength="$(( (vw - 10) * 10 ))">${val}</text>
  </g>
</svg>
SVG
echo "wrote $out ($val)"
