/*
Copyright (C) 2023-2026 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/
import { memo, useLayoutEffect, useRef } from 'react'

import { useTheme } from '@/context/theme-provider'

import type { GlobeProjection } from '../../lib/request-origin-globe'
import { worldLandDots } from '../../lib/world-land-dots'

function drawEarth(
  ctx: CanvasRenderingContext2D,
  globe: GlobeProjection,
  dark: boolean
) {
  const {
    cx,
    cy,
    radius: r,
    width,
    height,
    crop,
    sinLon,
    cosLon,
    sinLat,
    cosLat,
  } = globe
  ctx.clearRect(0, 0, width, height)
  // A fixed light source above the Pacific; only the land samples rotate.
  const sea = ctx.createRadialGradient(
    cx - r * 0.44,
    cy - r * 0.67,
    0,
    cx - r * 0.25,
    cy - r * 0.39,
    r * 1.38
  )
  sea.addColorStop(0, dark ? '#41403f' : '#fafaf9')
  sea.addColorStop(0.58, dark ? '#31302f' : '#efefec')
  sea.addColorStop(1, dark ? '#131212' : '#d3d4d1')
  ctx.beginPath()
  ctx.arc(cx, cy, r, 0, Math.PI * 2)
  ctx.fillStyle = sea
  ctx.fill()
  const rim = ctx.createRadialGradient(cx, cy, r * 0.83, cx, cy, r)
  rim.addColorStop(0, 'transparent')
  rim.addColorStop(1, dark ? '#e4d8bd1e' : '#8c857512')
  ctx.fillStyle = rim
  ctx.fill()
  const edge = ctx.createLinearGradient(
    cx - r * 0.32,
    cy - r,
    cx + r * 0.05,
    Math.min(height, cy + r)
  )
  edge.addColorStop(0, dark ? '#efead07a' : '#9f9d944d')
  edge.addColorStop(1, 'transparent')
  ctx.lineWidth = 0.9
  ctx.strokeStyle = edge
  ctx.stroke()

  let rows: Parameters<typeof worldLandDots>[0] = 436
  if (r < 238) rows = 169
  else if (r < 342) rows = 210
  else if (r < 560) rows = 256
  else if (r < 850) rows = 326
  const points = worldLandDots(rows)
  const dot = Math.max(0.58, Math.min(1.65, ((Math.PI * r) / rows) * 0.256))
  const styles = Array.from({ length: 14 }, () => new Path2D())
  for (let i = 0; i < points.length; i += 3) {
    const x = points[i] * cosLon - points[i + 2] * sinLon
    const along = points[i] * sinLon + points[i + 2] * cosLon
    const up = points[i + 1] * cosLat - along * sinLat
    const depth = points[i + 1] * sinLat + along * cosLat
    if (depth < 0.03) continue
    const px = cx + r * x,
      py = cy - r * up
    if (px < -2 || px > width + 2 || py < -2 || py > height + 2) continue
    const light = Math.max(
      0,
      Math.min(1, 0.16 + 0.54 * up - 0.38 * x + 0.51 * depth)
    )
    const value = Math.round(
      13 * (0.32 + 0.68 * light) * Math.min(1, depth * 4)
    )
    const size = dot * Math.min(1, 0.54 + 0.55 * depth)
    const group = styles[value]
    group.moveTo(px + size, py)
    group.arc(px, py, size, 0, Math.PI * 2)
  }
  ctx.fillStyle = dark ? '#ddd8cc' : '#57534e'
  const opacity = 0.56 - 0.18 * Math.min(1, Math.max(0, globe.camera.zoom - 1))
  for (let i = 1; i < styles.length; i++) {
    ctx.globalAlpha = (i / 13) * opacity
    ctx.fill(styles[i])
  }
  ctx.globalAlpha = 1
  if (crop > 0) {
    const fade = ctx.createLinearGradient(0, height * 0.71, 0, height)
    fade.addColorStop(0, 'transparent')
    fade.addColorStop(1, 'black')
    ctx.globalCompositeOperation = 'destination-out'
    ctx.globalAlpha = crop
    ctx.fillStyle = fade
    ctx.fillRect(0, 0, width, height)
    ctx.globalCompositeOperation = 'source-over'
    ctx.globalAlpha = 1
  }
}

// Stream batches update the SVG overlay without repainting the sphere.
export const RequestOriginEarth = memo(function RequestOriginEarth({
  globe,
}: {
  globe: GlobeProjection
}) {
  const canvas = useRef<HTMLCanvasElement>(null)
  const { resolvedTheme } = useTheme()
  useLayoutEffect(() => {
    const element = canvas.current
    if (!element || typeof Path2D === 'undefined') return
    const ctx = element.getContext('2d')
    if (!ctx) return
    const dpr = Math.min(window.devicePixelRatio || 1, 2)
    const width = Math.round(globe.width * dpr)
    const height = Math.round(globe.height * dpr)
    if (element.width !== width || element.height !== height) {
      element.width = width
      element.height = height
    }
    ctx.setTransform(width / globe.width, 0, 0, height / globe.height, 0, 0)
    drawEarth(ctx, globe, resolvedTheme === 'dark')
  }, [globe, resolvedTheme])
  return (
    <canvas
      ref={canvas}
      className='pointer-events-none absolute inset-0 size-full'
      data-origin-globe=''
      aria-hidden='true'
    />
  )
})
