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
import {
  CHINA_VIEW,
  PACIFIC_VIEW,
  globeRoutePaths,
  type GlobeProjection,
} from './request-origin-globe'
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
  const limit = Math.max(4, Math.min(18, Math.floor(canvas.width / 90)))
  const anchors = candidates
    .map((candidate) => ({
      ...candidate,
      x: (candidate.x - viewport.x) / scale + offsetX,
      y: (candidate.y - viewport.y) / scale + offsetY,
    }))
    .filter(
      ({ x, y }) => x >= 0 && x <= canvas.width && y >= 0 && y <= canvas.height
    )
    .sort((a, b) => b.priority - a.priority)
  const labeled: RequestOriginPosition[] = []
  for (const candidate of anchors) {
    if (labels.length === limit) break
    const { x, y } = candidate
    const city = candidate.id.startsWith('source:')
    // Let secondary names reappear as zoom separates nearby markers.
    if (
      city &&
      labeled.some((anchor) => Math.hypot(x - anchor.x, y - anchor.y) < 48)
    ) {
      continue
    }
    const width = Math.min(candidate.width, canvas.width - 2 * padding)
    if (width <= 0) continue
    const above = y - 18 - height
    const below = y + 18
    const first = city ? above : below
    const other = city ? below : above
    const positions = [
      { left: x - width / 2, top: first },
      { left: x + 18, top: first },
      { left: x - 18 - width, top: first },
      { left: x + 18, top: y - height / 2 },
      { left: x - 18 - width, top: y - height / 2 },
      { left: x - width / 2, top: other },
      { left: x + 18, top: other },
      { left: x - 18 - width, top: other },
      { left: x - width / 2, top: first + (city ? -14 : 14) },
      { left: x - width / 2, top: other + (city ? 14 : -14) },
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
        (top + height > canvas.height - 50 &&
          (left < 160 || left + width > canvas.width - 155)) ||
        anchors.some(
          (anchor) =>
            anchor.x > left - 7 &&
            anchor.x < left + width + 7 &&
            anchor.y > top - 7 &&
            anchor.y < top + height + 7
        ) ||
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
      labeled.push(candidate)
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

export function isDomesticRequestOrigin(
  point: Pick<RequestOriginPoint, 'country_code'>
): boolean {
  return ['CN', 'HK', 'MO', 'TW'].includes(point.country_code)
}

export function calculateRequestOriginLayout(
  points: readonly Pick<RequestOriginPoint, 'country_code'>[],
  destinations: readonly Pick<RequestOriginPoint, 'country_code'>[] = []
) {
  const domestic =
    points.length > 0 &&
    points.every(isDomesticRequestOrigin) &&
    destinations.every(isDomesticRequestOrigin)
  return domestic
    ? { mode: 'china' as const, camera: CHINA_VIEW }
    : { mode: 'world' as const, camera: PACIFIC_VIEW }
}

// Recorded processors disambiguate shared Hosts; legacy rows follow only a
// unique forwarding chain and never infer a branch from DNS.
export function requestOriginWaypoints(
  source: OriginCoordinates,
  destination: RequestOriginDestination,
  topology: RequestOriginTopology,
  processorNodeId = ''
): OriginCoordinates[] | null {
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
  return waypoints
}

export function createRequestOriginPulseRoute(
  globe: GlobeProjection,
  source: OriginCoordinates,
  destination: RequestOriginDestination,
  topology: RequestOriginTopology,
  count = 1,
  processorNodeId = ''
) {
  const waypoints = requestOriginWaypoints(
    source,
    destination,
    topology,
    processorNodeId
  )
  if (!waypoints) return null
  const projected = waypoints.map(globe.project)
  const arrival = projected.at(-1)
  if (!arrival || count <= 0) return null
  let length = 0
  for (let i = 1; i < projected.length; i++) {
    length = Math.max(
      length,
      Math.hypot(
        projected[i].x - projected[i - 1].x,
        projected[i].y - projected[i - 1].y
      )
    )
  }
  // Add lanes from the center out, leaving the existing trajectories in
  // place as traffic fluctuates. A small viewport has less space to fan out.
  const limit = Math.min(9, Math.max(2, 1 + Math.floor(length / 24)))
  const offsets = Array.from(
    { length: Math.min(count, limit) },
    (_, i) => (i % 2 ? 1 : -1) * Math.ceil(i / 2) * 7
  )
  const paths = globeRoutePaths(globe, waypoints, 'request', offsets)
  if (!paths.length) return null
  return {
    lanes: paths.map((path, i) => ({
      path,
      offset: offsets[i],
      phase: (i * 0.382) % 1,
    })),
    arrival,
  }
}
