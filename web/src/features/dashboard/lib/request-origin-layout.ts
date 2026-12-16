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
import type {
  RequestOriginTopology,
  RequestOriginTopologyEdge,
} from './request-origin-topology'
import type {
  RequestOriginDestination,
  RequestOriginPoint,
} from './request-origins-api'

type OriginCoordinates = Pick<RequestOriginPoint, 'latitude' | 'longitude'>

export function buildRequestOriginForwardPaths(
  topology: RequestOriginTopology
): { nodes: string[]; edges: string[] }[] {
  const nodes = new Map(topology.nodes.map((node) => [node.id, node]))
  const edges = topology.edges.filter(
    (edge) =>
      edge.kind === 'forward' &&
      nodes.has(edge.source) &&
      nodes.has(edge.target)
  )
  const outgoing = new Map<string, typeof edges>()
  for (const edge of edges) {
    const group = outgoing.get(edge.source) ?? []
    group.push(edge)
    outgoing.set(edge.source, group)
  }
  const starts = edges.filter(
    (edge) => nodes.get(edge.source)?.kind === 'ingress'
  )
  const others = edges.filter(
    (edge) => nodes.get(edge.source)?.kind !== 'ingress'
  )
  const covered = new Set<string>()
  const paths: { nodes: string[]; edges: string[] }[] = []
  for (const start of [...starts, ...others]) {
    // Shared suffixes remain in each ingress chain. Coverage only suppresses
    // redundant disconnected segments, never cuts an ingress off at a merge.
    if (covered.has(start.id) && nodes.get(start.source)?.kind !== 'ingress') {
      continue
    }
    const path = { nodes: [start.source], edges: [] as string[] }
    const visited = new Set([start.source])
    let current = start
    while (true) {
      path.edges.push(current.id)
      path.nodes.push(current.target)
      covered.add(current.id)
      if (
        visited.has(current.target) ||
        nodes.get(current.target)?.kind === 'processor'
      ) {
        break
      }
      visited.add(current.target)
      const next = outgoing.get(current.target) ?? []
      // Split only at a branch; enumerating all combinations could explode.
      if (next.length !== 1) break
      current = next[0]
    }
    paths.push(path)
  }
  return paths
}

export function findRequestOriginTopologyPath(
  topology: RequestOriginTopology,
  sourceId: string,
  targetId: string,
  kind: RequestOriginTopologyEdge['kind']
): RequestOriginTopology['nodes'] | null {
  const nodes = new Map(topology.nodes.map((node) => [node.id, node]))
  const source = nodes.get(sourceId)
  if (!source || !nodes.has(targetId)) return null
  const outgoing = new Map<string, RequestOriginTopologyEdge[]>()
  const incoming = new Map<string, RequestOriginTopologyEdge[]>()
  for (const edge of topology.edges) {
    if (
      edge.kind !== kind ||
      !nodes.has(edge.source) ||
      !nodes.has(edge.target) ||
      edge.source === targetId ||
      (edge.source !== sourceId && nodes.get(edge.source)?.kind === 'processor')
    ) {
      continue
    }
    const next = outgoing.get(edge.source) ?? []
    next.push(edge)
    outgoing.set(edge.source, next)
    const previous = incoming.get(edge.target) ?? []
    previous.push(edge)
    incoming.set(edge.target, previous)
  }
  const reachable = new Set([targetId])
  const pending = [targetId]
  for (let index = 0; index < pending.length; index++) {
    for (const edge of incoming.get(pending[index]) ?? []) {
      if (reachable.has(edge.source)) continue
      reachable.add(edge.source)
      pending.push(edge.source)
    }
  }
  if (!reachable.has(sourceId)) return null
  const path = [source]
  const visited = new Set([sourceId])
  let current = source
  while (current.id !== targetId) {
    const next = (outgoing.get(current.id) ?? []).filter((edge) =>
      reachable.has(edge.target)
    )
    if (next.length !== 1 || visited.has(next[0].target)) return null
    const target = nodes.get(next[0].target)
    if (!target) return null
    path.push(target)
    visited.add(target.id)
    current = target
  }
  return path
}

export interface RequestOriginPosition {
  x: number
  y: number
}

export interface RequestOriginViewport extends RequestOriginPosition {
  width: number
  height: number
}

export interface RequestOriginLabelCandidate extends RequestOriginPosition {
  id: string
  width: number
  priority: number
}

export interface RequestOriginLabelPlacement extends RequestOriginPosition {
  id: string
  left: number
  top: number
  width: number
  height: number
}

// Labels are laid out in screen pixels so zoom reveals nearby places without
// enlarging text or moving geographic markers. All node kinds share the space.
export function placeRequestOriginLabels(
  candidates: readonly RequestOriginLabelCandidate[],
  viewport: RequestOriginViewport,
  canvas: { width: number; height: number }
): RequestOriginLabelPlacement[] {
  const scale = Math.max(
    viewport.width / canvas.width,
    viewport.height / canvas.height
  )
  const offsetX = (canvas.width - viewport.width / scale) / 2
  const offsetY = (canvas.height - viewport.height / scale) / 2
  const labels: RequestOriginLabelPlacement[] = []
  const padding = 8
  const height = 22
  for (const candidate of [...candidates].sort(
    (a, b) => b.priority - a.priority
  )) {
    const x = (candidate.x - viewport.x) / scale + offsetX
    const y = (candidate.y - viewport.y) / scale + offsetY
    if (x < 0 || x > canvas.width || y < 0 || y > canvas.height) continue
    const width = Math.min(candidate.width, canvas.width - 2 * padding)
    const positions = [
      { left: x - width / 2, top: y - 18 - height },
      { left: x - width / 2, top: y + 18 },
      { left: x + 18, top: y - height / 2 },
      { left: x - 18 - width, top: y - height / 2 },
    ]
    for (const position of positions) {
      const left = Math.max(
        padding,
        Math.min(canvas.width - padding - width, position.left)
      )
      const top = Math.max(
        padding,
        Math.min(canvas.height - padding - height, position.top)
      )
      if (
        labels.some(
          (label) =>
            left < label.left + label.width + 4 &&
            left + width + 4 > label.left &&
            top < label.top + label.height + 4 &&
            top + height + 4 > label.top
        )
      ) {
        continue
      }
      labels.push({
        id: candidate.id,
        left,
        top,
        width,
        height,
        x: viewport.x + (left + width / 2 - offsetX) * scale,
        y: viewport.y + (top + height / 2 - offsetY) * scale,
      })
      break
    }
  }
  return labels
}

export interface RequestOriginLayout {
  viewBox: string
  mode: 'china' | 'world'
  width: number
  height: number
  scale: number
}

export function projectRequestOrigin(
  point: OriginCoordinates
): RequestOriginPosition {
  const longitude = ((((point.longitude - 110 + 180) % 360) + 360) % 360) - 180
  return {
    x: ((longitude + 180) * 1000) / 360,
    y: ((90 - point.latitude) * 500) / 180,
  }
}

export function isDomesticRequestOrigin(
  point: Pick<RequestOriginPoint, 'country_code'>
): boolean {
  return ['CN', 'HK', 'MO', 'TW'].includes(point.country_code)
}

export function calculateRequestOriginLayout(
  points: readonly Pick<RequestOriginPoint, 'country_code'>[],
  destinations: readonly Pick<RequestOriginPoint, 'country_code'>[] = []
): RequestOriginLayout {
  const domestic =
    points.length > 0 &&
    points.every(isDomesticRequestOrigin) &&
    destinations.every(isDomesticRequestOrigin)
  const width = domestic ? 220 : 1000
  const height = domestic ? 155 : 500
  return {
    // China bounds include route curvature and marker halos around the edges.
    viewBox: domestic ? '374.44 70 220 155' : '0 0 1000 500',
    mode: domestic ? 'china' : 'world',
    width,
    height,
    // Preserve marker sizes in the map's existing 2:1 SVG viewport.
    scale: Math.max(width / 1000, height / 500),
  }
}

export function createRequestOriginRoute(
  point: OriginCoordinates,
  destination: OriginCoordinates,
  side: 'above' | 'below' = 'above',
  bendOffset = 0
): string | null {
  const origin = projectRequestOrigin(point)
  const gateway = projectRequestOrigin(destination)
  const distance = Math.hypot(origin.x - gateway.x, origin.y - gateway.y)
  if (distance < 0.5) return null

  const controlX =
    (origin.x + gateway.x) / 2 -
    ((gateway.y - origin.y) / distance) * bendOffset
  const bend = Math.min(72, distance * 0.22)
  let controlY = Math.max(8, Math.min(origin.y, gateway.y) - bend)
  if (side === 'below') {
    controlY = Math.min(492, Math.max(origin.y, gateway.y) + bend)
  }
  controlY += ((gateway.x - origin.x) / distance) * bendOffset
  return `M ${origin.x} ${origin.y} Q ${controlX} ${controlY} ${gateway.x} ${gateway.y}`
}

// Recorded processors disambiguate shared Hosts; legacy rows follow only a
// unique forwarding chain and never infer a branch from DNS.
export function createRequestOriginPulseRoute(
  source: OriginCoordinates,
  destination: RequestOriginDestination,
  topology: RequestOriginTopology,
  bendOffset = 0,
  processorNodeId = ''
): { path: string; arrival: RequestOriginPosition } | null {
  const host = destination.host.trim().toLowerCase()
  const nodes = new Map(topology.nodes.map((node) => [node.id, node]))
  let node: RequestOriginTopology['nodes'][number] | undefined
  for (const entry of topology.nodes) {
    if (entry.hosts.some((value) => value.trim().toLowerCase() === host)) {
      node = entry
    }
  }
  let location =
    destination.status === 'located' ? destination.location : undefined
  if (node?.locationMode === 'manual') location = node.location
  const waypoints: OriginCoordinates[] = [source]
  const processors = processorNodeId
    ? topology.nodes.filter((entry) => entry.nodeId === processorNodeId)
    : []
  if (processors.length > 0) {
    if (processors.length !== 1 || processors[0].kind !== 'processor') {
      return null
    }
    const target = processors[0]
    if (!target.location || target.locationMode === 'logical') return null
    const path = findRequestOriginTopologyPath(
      topology,
      node?.id ?? target.id,
      target.id,
      'forward'
    )
    if (!path) return null
    if (!node && location) waypoints.push(location)
    for (const entry of path) {
      if (entry.locationMode === 'logical') continue
      const position = entry.id === node?.id ? location : entry.location
      if (!position) return null
      waypoints.push(position)
    }
  } else {
    if (
      !location ||
      node?.locationMode === 'logical' ||
      (processorNodeId && node?.kind === 'processor')
    ) {
      return null
    }
    waypoints.push(location)
    const visited = new Set<string>()
    // An unconfigured recorded processor still proves the ingress, not a branch.
    while (!processorNodeId && node && node.kind !== 'processor') {
      visited.add(node.id)
      const next = topology.edges.filter(
        (edge) => edge.kind === 'forward' && edge.source === node?.id
      )
      if (next.length !== 1 || visited.has(next[0].target)) break
      const target = nodes.get(next[0].target)
      if (!target?.location || target.locationMode === 'logical') break
      waypoints.push(target.location)
      node = target
    }
  }
  let path = ''
  for (let index = 1; index < waypoints.length; index++) {
    const segment = createRequestOriginRoute(
      waypoints[index - 1],
      waypoints[index],
      'above',
      bendOffset
    )
    if (!segment) continue
    path += path ? segment.slice(segment.indexOf(' Q ')) : segment
  }
  const arrival = waypoints.at(-1)
  if (!path || !arrival) return null
  return { path, arrival: projectRequestOrigin(arrival) }
}

export function clampRequestOriginViewport(
  viewport: RequestOriginViewport
): RequestOriginViewport {
  return {
    ...viewport,
    x:
      viewport.width >= 1000
        ? (1000 - viewport.width) / 2
        : Math.max(0, Math.min(1000 - viewport.width, viewport.x)),
    y:
      viewport.height >= 500
        ? (500 - viewport.height) / 2
        : Math.max(0, Math.min(500 - viewport.height, viewport.y)),
  }
}

export function zoomRequestOriginViewport(
  viewport: RequestOriginViewport,
  factor: number,
  anchor: RequestOriginPosition = { x: 0.5, y: 0.5 }
): RequestOriginViewport {
  const aspect = viewport.width / viewport.height
  const width = Math.max(
    40,
    Math.min(Math.max(1000, 500 * aspect), viewport.width * factor)
  )
  const height = width / aspect
  return clampRequestOriginViewport({
    x: viewport.x + (viewport.width - width) * anchor.x,
    y: viewport.y + (viewport.height - height) * anchor.y,
    width,
    height,
  })
}
