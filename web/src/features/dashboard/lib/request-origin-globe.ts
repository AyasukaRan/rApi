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
import type { RequestOriginLocation } from './request-origins-api'

export type Coordinates = Pick<RequestOriginLocation, 'latitude' | 'longitude'>
export type ScreenPoint = { x: number; y: number }
export type GlobeSize = { width: number; height: number }
export type GlobeCamera = Coordinates & { zoom: number; horizon: number }
export type GlobeVector = readonly [number, number, number]
export type GlobeLane = 'request' | 'config' | 'logs' | 'traces'

export const PACIFIC_VIEW: GlobeCamera = {
  longitude: -169,
  latitude: 25,
  zoom: 1,
  horizon: 1,
}
export const CHINA_VIEW: GlobeCamera = {
  longitude: 105,
  latitude: 35,
  zoom: 1.8,
  horizon: 0,
}
export const MIN_ZOOM = 0.73
export const MAX_ZOOM = 9

const radians = Math.PI / 180
const clamp = (x: number, min: number, max: number) =>
  Math.max(min, Math.min(max, x))

export function wrapLongitude(x: number) {
  return ((((x + 180) % 360) + 360) % 360) - 180
}

export function turnGlobe(
  view: GlobeCamera,
  dx: number,
  dy: number
): GlobeCamera {
  return {
    ...view,
    longitude: wrapLongitude(view.longitude + dx),
    latitude: clamp(view.latitude + dy, -89, 89),
  }
}

function unitVector(point: Coordinates): GlobeVector {
  const lon = radians * point.longitude
  const lat = radians * point.latitude
  return [
    Math.sin(lon) * Math.cos(lat),
    Math.sin(lat),
    Math.cos(lon) * Math.cos(lat),
  ]
}

// Average on the sphere so a route that crosses the date line stays in view.
export function focusGlobe(points: readonly Coordinates[]): GlobeCamera {
  const vectors = points.map(unitVector)
  let x = 0,
    y = 0,
    z = 0
  for (const v of vectors) {
    x += v[0]
    y += v[1]
    z += v[2]
  }
  const length = Math.hypot(x, y, z)
  if (!points.length) return PACIFIC_VIEW
  if (length < 1e-6) {
    return {
      longitude: points[0].longitude,
      latitude: points[0].latitude,
      zoom: 1,
      horizon: 0,
    }
  }
  const depth = Math.min(
    ...vectors.map((v) => (x * v[0] + y * v[1] + z * v[2]) / length)
  )
  const spread = Math.sqrt(Math.max(0, 1 - depth * depth))
  return {
    latitude: Math.atan2(y, Math.hypot(x, z)) / radians,
    longitude: Math.atan2(x, z) / radians,
    zoom: depth <= 0 ? 1 : clamp(0.66 / Math.max(0.11, spread), 1, 6),
    horizon: 0,
  }
}

export function globeProjection(camera: GlobeCamera, size: GlobeSize) {
  const { width, height } = size
  const t = clamp((camera.zoom - MIN_ZOOM) / (1 - MIN_ZOOM), 0, 1)
  const crop = camera.horizon * t * t * (3 - 2 * t)
  const round = Math.min(width * 0.461, height * 0.433)
  const near = Math.min(width * 0.527, height * 0.986)
  const radius = (round + (near - round) * crop) * camera.zoom
  const cx = width / 2
  const center = height * 0.492
  const top = height * (width / height < 1.36 ? 0.127 : 0.067)
  const cy =
    center + (Math.max(top + near, center + height * 0.206) - center) * crop
  const sinLon = Math.sin(camera.longitude * radians)
  const cosLon = Math.cos(camera.longitude * radians)
  const sinLat = Math.sin(camera.latitude * radians)
  const cosLat = Math.cos(camera.latitude * radians)

  function position([x, y, z]: GlobeVector) {
    const u = x * cosLon - z * sinLon
    const v = x * sinLon + z * cosLon
    const up = y * cosLat - v * sinLat
    const depth = y * sinLat + v * cosLat
    return {
      x: Math.round((cx + u * radius) * 100) / 100,
      y: Math.round((cy - up * radius) * 100) / 100,
      visible: depth >= 0 || u * u + up * up > 1.00001,
    }
  }
  return {
    ...size,
    camera,
    cx,
    cy,
    radius,
    crop,
    sinLon,
    cosLon,
    sinLat,
    cosLat,
    position,
    project: (point: Coordinates) => position(unitVector(point)),
  }
}

export type GlobeProjection = ReturnType<typeof globeProjection>

export function zoomGlobe(
  view: GlobeCamera,
  size: GlobeSize,
  factor: number,
  anchor?: ScreenPoint
): GlobeCamera {
  const zoom = clamp(view.zoom * factor, MIN_ZOOM, MAX_ZOOM)
  if (zoom === view.zoom) return view
  const from = globeProjection(view, size)
  const next = { ...view, zoom }
  const to = globeProjection(next, size)
  const pixel =
    anchor &&
    Math.hypot(anchor.x - from.cx, anchor.y - from.cy) < from.radius * 0.96
      ? anchor
      : { x: from.cx, y: size.height / 2 }
  const x = (pixel.x - from.cx) / from.radius
  const y = (from.cy - pixel.y) / from.radius
  const z = Math.sqrt(Math.max(0, 1 - x * x - y * y))
  const v = z * from.cosLat - y * from.sinLat
  const latitudeSin = from.cosLat * y + from.sinLat * z
  const u = (pixel.x - to.cx) / to.radius
  const b = (to.cy - pixel.y) / to.radius
  // A point near the limb can leave the disc when zooming out.
  if (u * u + b * b >= 1 || v <= 0 || latitudeSin * latitudeSin >= 1 - u * u) {
    return next
  }
  const depth = Math.sqrt(1 - u * u - b * b)
  const pitch =
    Math.asin(latitudeSin / Math.sqrt(1 - u * u)) - Math.atan2(b, depth)
  const delta =
    Math.atan2(x, v) -
    Math.atan2(u, depth * Math.cos(pitch) - b * Math.sin(pitch))
  return {
    ...next,
    latitude: clamp(pitch / radians, -89, 89),
    longitude: wrapLongitude(view.longitude + delta / radians),
  }
}

const laneBend: Record<GlobeLane, number> = {
  request: -0.14,
  config: -0.07,
  logs: -0.265,
  traces: 0.075,
}

// Sample elevated great-circle legs. Split at the limb so a hidden section
// never becomes a straight chord across the front of the globe.
export function globeRoute(
  globe: GlobeProjection,
  points: readonly Coordinates[],
  lane: GlobeLane = 'request',
  offset = 0
) {
  return globeRoutePaths(globe, points, lane, [offset])[0] ?? null
}

// Project each great-circle sample once. Applying spacing perpendicular to
// the projected leg keeps parallel strokes apart even near the horizon.
export function globeRoutePaths(
  globe: GlobeProjection,
  points: readonly Coordinates[],
  lane: GlobeLane,
  offsets: readonly number[]
) {
  const parts = offsets.map((): string[] => [])
  const outer = Math.max(...offsets.map(Math.abs))
  let connected = false
  let hasSegment = false
  for (let i = 1; i < points.length; i++) {
    const a = unitVector(points[i - 1])
    const b = unitVector(points[i])
    const theta = Math.acos(
      clamp(a[0] * b[0] + a[1] * b[1] + a[2] * b[2], -1, 1)
    )
    if (theta < 1e-6) continue
    let nx = a[1] * b[2] - a[2] * b[1]
    let ny = a[2] * b[0] - a[0] * b[2]
    let nz = a[0] * b[1] - a[1] * b[0]
    if (Math.hypot(nx, ny, nz) < 1e-8) {
      // Antipodal endpoints have no unique tangent.
      nx = -a[2]
      ny = 0
      nz = a[0]
      if (Math.abs(a[1]) > 0.99) {
        nx = 0
        ny = a[2]
        nz = -a[1]
      }
    }
    const norm = Math.hypot(nx, ny, nz)
    nx /= norm
    ny /= norm
    nz /= norm
    const tx = ny * a[2] - nz * a[1],
      ty = nz * a[0] - nx * a[2],
      tz = nx * a[1] - ny * a[0]
    const start = globe.position(a)
    const end = globe.position(b)
    const dx = end.x - start.x
    const dy = end.y - start.y
    // On a short final hop, constrain the outer lane to a quarter of the
    // leg length. Never move the endpoints or an intermediate relay.
    const scale = Math.max(1, Math.hypot(dx, dy), outer * 4)
    const bend = (ny < 0 ? -1 : 1) * laneBend[lane] * Math.min(theta, 1)
    const lift = Math.min(lane === 'request' ? 0.06 : 0.13, theta * 0.25)
    const steps = Math.max(24, Math.ceil(theta * 36))
    for (let j = i === 1 || !connected ? 0 : 1; j <= steps; j++) {
      const t = j / steps
      const wave = Math.sin(Math.PI * t)
      const cos = Math.cos(t * theta),
        sin = Math.sin(t * theta)
      const h = bend * wave
      const k = (1 + wave * lift) / Math.sqrt(1 + h * h)
      const p = globe.position([
        (a[0] * cos + tx * sin + nx * h) * k,
        (a[1] * cos + ty * sin + ny * h) * k,
        (a[2] * cos + tz * sin + nz * h) * k,
      ])
      if (!p.visible) {
        connected = false
        continue
      }
      if (connected) hasSegment = true
      const taper = wave / scale
      for (let k = 0; k < offsets.length; k++) {
        const shift = offsets[k] * taper
        const x = Math.round((p.x - dy * shift) * 100) / 100
        const y = Math.round((p.y + dx * shift) * 100) / 100
        parts[k].push(`${connected ? 'L' : 'M'} ${x} ${y}`)
      }
      connected = true
    }
  }
  return hasSegment ? parts.map((path) => path.join(' ')) : []
}
