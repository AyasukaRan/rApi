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
import { describe, expect, it } from 'vitest'

import {
  globeProjection,
  globeRoute,
  zoomGlobe,
  turnGlobe,
  focusGlobe,
  PACIFIC_VIEW,
  CHINA_VIEW,
  MIN_ZOOM,
  MAX_ZOOM,
} from '../request-origin-globe'
import {
  buildRequestOriginForwardPaths,
  calculateRequestOriginLayout,
  createRequestOriginPulseRoute,
  placeRequestOriginLabels,
} from '../request-origin-layout'
import type { RequestOriginTopology } from '../request-origin-topology'

describe('request origin map layout', () => {
  const destination = { longitude: 110.779997, latitude: 32.570039 }
  const size = { width: 1000, height: 500 }
  const world = globeProjection(PACIFIC_VIEW, size)
  const projectRequestOrigin = world.project
  it('places both Pacific coasts on the near surface and hides the opposite side', () => {
    const east = projectRequestOrigin(destination)
    const west = projectRequestOrigin({ longitude: -96.8, latitude: 32.8 })
    expect(east.visible).toBe(true)
    expect(west.visible).toBe(true)
    expect(east.x).toBeLessThan(500)
    expect(west.x).toBeGreaterThan(500)
    expect(projectRequestOrigin({ longitude: 11, latitude: -25 }).visible).toBe(
      false
    )
    expect(projectRequestOrigin({ longitude: 263.2, latitude: 32.8 })).toEqual(
      west
    )
  })
  it('centers a date-line route over the Pacific and handles the polar and antipodal limits', () => {
    const ends = [
      { longitude: 179, latitude: 62 },
      { longitude: -179, latitude: 62 },
    ]
    expect(Math.abs(focusGlobe(ends).longitude)).toBeCloseTo(180)
    for (const route of [
      ends,
      [
        { longitude: 0, latitude: 90 },
        { longitude: 0, latitude: -90 },
      ],
      [
        { longitude: 180, latitude: 0 },
        { longitude: 0, latitude: 0 },
      ],
    ]) {
      const path = globeRoute(world, route)
      expect(path).toMatch(/^M /)
      expect(path).not.toMatch(/NaN|Infinity/)
    }
    expect(
      globeRoute(world, [
        { longitude: 11, latitude: -25 },
        { longitude: 15, latitude: -28 },
      ])
    ).toBeNull()
  })

  it('zooms to China when every source is domestic and keeps the gateway visible', () => {
    const layout = calculateRequestOriginLayout(
      ['CN', 'HK', 'MO', 'TW'].map((country_code) => ({ country_code }))
    )
    expect(layout.mode).toBe('china')
    expect(layout.camera.zoom).toBeGreaterThan(PACIFIC_VIEW.zoom)
    const china = globeProjection(layout.camera, size)
    for (const point of [
      { longitude: 70, latitude: 56 },
      { longitude: 138, latitude: 15 },
      destination,
    ]) {
      const position = china.project(point)
      expect(position.visible).toBe(true)
      expect(position.x).toBeGreaterThan(0)
      expect(position.x).toBeLessThan(size.width)
      expect(position.y).toBeGreaterThan(0)
      expect(position.y).toBeLessThan(size.height)
    }
  })

  it.each([
    { countries: [] },
    { countries: ['CN', 'US'] },
    { countries: ['CN', ''] },
    { countries: ['CN', 'ZZ'] },
  ])(
    'keeps a world view for empty, foreign, or unknown source countries: $countries',
    ({ countries }) => {
      const layout = calculateRequestOriginLayout(
        countries.map((country_code) => ({ country_code }))
      )
      expect(layout.mode).toBe('world')
      expect(layout.camera).toEqual(PACIFIC_VIEW)
    }
  )

  it('keeps the world view when a foreign source is outside the top 500', () => {
    const points = Array.from({ length: 500 }, () => ({ country_code: 'CN' }))
    points.push({ country_code: 'US' })
    expect(calculateRequestOriginLayout(points).mode).toBe('world')
  })

  it('connects sources to the supplied Host location with finite curved paths', () => {
    for (const point of [
      { longitude: 121.434559, latitude: 31.218398 },
      { longitude: -122.3996, latitude: 37.784263 },
    ]) {
      const route = globeRoute(world, [point, destination])
      expect(route).not.toBeNull()
      if (!route) throw new Error('Expected a route to Shiyan')
      const coordinates = route
        .split(/[ML\s]+/)
        .filter(Boolean)
        .map(Number)
      expect(coordinates.every(Number.isFinite)).toBe(true)
      const source = projectRequestOrigin(point)
      const gateway = projectRequestOrigin(destination)
      expect(coordinates.slice(0, 2)).toEqual([source.x, source.y])
      expect(coordinates.slice(-2)).toEqual([gateway.x, gateway.y])
      expect(coordinates.length).toBeGreaterThan(6)
    }
  })

  it('follows only an unambiguous forward chain for a live Host request', () => {
    const source = { longitude: 139.69, latitude: 35.68 }
    const host = {
      destination_id: 'entry',
      host: ' API.EXAMPLE.COM:443 ',
      display_name: '',
      status: 'located' as const,
      location_source: 'ip' as const,
      count: 1,
      last_seen: 100,
      location: {
        ...destination,
        country_code: 'CN',
        country: 'China',
        region: '',
        city: '',
      },
    }
    const processor = { ...host.location, longitude: 121.47, latitude: 31.23 }
    const topology: RequestOriginTopology = {
      nodes: [
        {
          id: 'entry',
          kind: 'ingress',
          name: 'Entry',
          hosts: ['api.example.com:443'],
          nodeId: '',
          locationMode: 'auto',
        },
        {
          id: 'relay',
          kind: 'relay',
          name: 'Relay',
          hosts: [],
          nodeId: '',
          locationMode: 'manual',
          location: host.location,
        },
        {
          id: 'processor',
          kind: 'processor',
          name: 'Processor',
          hosts: [],
          nodeId: 'home',
          locationMode: 'manual',
          location: processor,
        },
      ],
      edges: [
        {
          id: 'first',
          source: 'entry',
          target: 'relay',
          kind: 'forward',
          label: '',
        },
        {
          id: 'second',
          source: 'relay',
          target: 'processor',
          kind: 'forward',
          label: '',
        },
        {
          id: 'sync',
          source: 'entry',
          target: 'processor',
          kind: 'config_sync',
          label: '',
        },
      ],
    }
    const flight = createRequestOriginPulseRoute(world, source, host, topology)
    const arrival = projectRequestOrigin(processor)
    expect(flight?.arrival).toEqual(arrival)
    const entry = projectRequestOrigin(host.location)
    expect(flight?.lanes[0].path).toContain(`${entry.x} ${entry.y} L `)
    expect(flight?.lanes[0].path.endsWith(`${arrival.x} ${arrival.y}`)).toBe(
      true
    )
    const parallel = createRequestOriginPulseRoute(
      world,
      source,
      host,
      topology,
      3
    )
    expect(new Set(parallel?.lanes.map((lane) => lane.path)).size).toBe(3)
    for (const { path } of parallel?.lanes ?? []) {
      expect(path.split(' L ')[0]).toBe(flight?.lanes[0].path.split(' L ')[0])
      expect(path).toContain(`${entry.x} ${entry.y} L `)
      expect(path.endsWith(`${arrival.x} ${arrival.y}`)).toBe(true)
    }
    const unknown = createRequestOriginPulseRoute(
      world,
      source,
      { ...host, host: 'other.example.com' },
      topology
    )
    expect(unknown?.arrival).toEqual(projectRequestOrigin(host.location))
    expect(
      createRequestOriginPulseRoute(
        world,
        source,
        host,
        { nodes: [], edges: [] },
        1,
        'unconfigured-processor'
      )?.arrival
    ).toEqual(projectRequestOrigin(host.location))

    const unmapped = { ...host, status: 'unmapped' as const }
    expect(
      createRequestOriginPulseRoute(world, source, unmapped, topology)
    ).toBeNull()
    topology.nodes[0].locationMode = 'manual'
    topology.nodes[0].location = host.location
    expect(
      createRequestOriginPulseRoute(
        world,
        source,
        { ...unmapped, location: undefined },
        topology
      )?.arrival
    ).toEqual(arrival)
    topology.nodes[0].locationMode = 'auto'

    const secondProcessor = { ...processor, longitude: -96.8, latitude: 32.8 }
    topology.nodes.push({
      id: 'second-processor',
      name: 'Second processor',
      kind: 'processor',
      hosts: [],
      nodeId: 'satellite',
      locationMode: 'manual',
      location: secondProcessor,
    })
    topology.edges.push({
      id: 'second-branch',
      source: 'entry',
      target: 'second-processor',
      kind: 'forward',
      label: '',
    })
    topology.nodes[0].locationMode = 'logical'
    expect(
      createRequestOriginPulseRoute(world, source, host, topology, 1, 'home')
        ?.arrival
    ).toEqual(arrival)
    expect(
      createRequestOriginPulseRoute(
        world,
        source,
        host,
        topology,
        1,
        'satellite'
      )?.arrival
    ).toEqual(projectRequestOrigin(secondProcessor))
    expect(
      createRequestOriginPulseRoute(world, source, host, topology, 1, 'unknown')
    ).toBeNull()
    topology.nodes[0].locationMode = 'auto'

    topology.edges.push({
      id: 'branch',
      source: 'entry',
      target: 'processor',
      kind: 'forward',
      label: '',
    })
    expect(
      createRequestOriginPulseRoute(world, source, host, topology)?.arrival
    ).toEqual(projectRequestOrigin(host.location))
    expect(
      createRequestOriginPulseRoute(world, source, host, topology, 1, 'home')
    ).toBeNull()
    topology.edges.pop()
    topology.edges.push({
      id: 'cycle',
      source: 'relay',
      target: 'entry',
      kind: 'forward',
      label: '',
    })
    expect(
      createRequestOriginPulseRoute(world, source, host, topology, 1, 'home')
    ).toBeNull()
    topology.nodes[0].locationMode = 'logical'
    expect(
      createRequestOriginPulseRoute(world, source, host, topology)
    ).toBeNull()
    expect(
      createRequestOriginPulseRoute(
        world,
        source,
        { ...host, location: undefined },
        { nodes: [], edges: [] }
      )
    ).toBeNull()
  })

  it('spreads a busy US route into distinct tracks and reduces the number on a phone', () => {
    const west = { latitude: 45.52, longitude: -122.99 }
    const texas = {
      city: 'Dallas',
      region: 'Texas',
      country: 'United States',
      country_code: 'US',
      latitude: 32.78,
      longitude: -96.8,
    }
    const host = {
      destination_id: 'us',
      host: 'us.example.test',
      display_name: 'USA',
      status: 'located' as const,
      location_source: 'dns' as const,
      count: 1,
      last_seen: 1,
      location: texas,
    }
    const topology = { nodes: [], edges: [] }
    const wide = globeProjection(PACIFIC_VIEW, { width: 1600, height: 750 })
    const phone = globeProjection(PACIFIC_VIEW, { width: 350, height: 310 })
    const busy = createRequestOriginPulseRoute(wide, west, host, topology, 180)
    const small = createRequestOriginPulseRoute(
      phone,
      west,
      host,
      topology,
      180
    )
    expect(busy?.lanes).toHaveLength(9)
    expect(small?.lanes.length).toBeGreaterThan(1)
    expect(small?.lanes.length).toBeLessThan(9)
    for (const flight of [busy, small]) {
      if (!flight) throw new Error('Missing Dallas flight')
      const middle = flight.lanes.map(({ path }) => {
        const coords = path.slice(2).split(' L ')
        return coords[Math.floor(coords.length / 2)].split(' ').map(Number)
      })
      for (const [i, [x, y]] of middle.entries()) {
        for (const [otherX, otherY] of middle.slice(0, i)) {
          expect(Math.hypot(x - otherX, y - otherY)).toBeGreaterThan(5)
        }
      }
    }
  })

  it('separates parallel vertical routes without moving their geographic endpoints', () => {
    const source = { ...destination, latitude: 40 }
    const paths = [12, -12].map((offset) =>
      globeRoute(world, [source, destination], 'request', offset)
    )
    const controls = paths.map((path) => path?.split(' L ')[1].split(' ')[0])
    expect(new Set(controls).size).toBe(2)
    for (const path of paths) {
      const origin = projectRequestOrigin(source)
      const target = projectRequestOrigin(destination)
      expect(path?.startsWith(`M ${origin.x} ${origin.y} L `)).toBe(true)
      expect(path?.endsWith(`${target.x} ${target.y}`)).toBe(true)
    }
  })

  it('omits a flight when the source is already at the gateway', () => {
    expect(globeRoute(world, [destination, destination])).toBeNull()
  })

  it('uses a world view for a domestic source routed to a foreign Host', () => {
    expect(
      calculateRequestOriginLayout(
        [{ country_code: 'CN' }],
        [{ country_code: 'US' }]
      ).mode
    ).toBe('world')
    const source = { longitude: 116.4, latitude: 39.9 }
    const us = { longitude: -118.24, latitude: 34.05 }
    const target = projectRequestOrigin(us)
    expect(globeRoute(world, [source, us])).toMatch(
      new RegExp(`${target.x} ${target.y}$`)
    )
  })

  it('keeps a geographic point under the wheel and bounds the camera zoom', () => {
    const china = globeProjection(CHINA_VIEW, size)
    const anchor = china.project(destination)
    const zoomed = zoomGlobe(CHINA_VIEW, size, 1.65, anchor)
    const after = globeProjection(zoomed, size).project(destination)
    expect(Math.hypot(after.x - anchor.x, after.y - anchor.y)).toBeLessThan(
      0.03
    )
    expect(zoomGlobe(zoomed, size, 100).zoom).toBe(MAX_ZOOM)
    expect(zoomGlobe(zoomed, size, 0.001).zoom).toBe(MIN_ZOOM)
  })
  it('rotates across the date line and stops before the poles invert', () => {
    expect(turnGlobe(PACIFIC_VIEW, -25, 120)).toMatchObject({
      longitude: 166,
      latitude: 89,
    })
    expect(turnGlobe(PACIFIC_VIEW, 395, -125)).toMatchObject({
      longitude: -134,
      latitude: -89,
    })
  })

  it('places visible city, ingress and processor labels in one collision-free screen layout', () => {
    const candidates = [
      { id: 'offscreen', x: 800, y: 150, width: 130, priority: 100 },
      { id: 'selected-city', x: 501, y: 150, width: 96, priority: 50 },
      { id: 'ingress', x: 500, y: 150, width: 150, priority: 40 },
      { id: 'processor', x: 502, y: 151, width: 120, priority: 30 },
      { id: 'edge-city', x: 401, y: 101, width: 110, priority: 20 },
    ]
    const labels = placeRequestOriginLabels(
      candidates,
      { x: 400, y: 100, width: 220, height: 155 },
      { width: 440, height: 310 }
    )
    expect(labels.map((label) => label.id)).toEqual([
      'selected-city',
      'ingress',
      'processor',
      'edge-city',
    ])
    for (const label of labels) {
      expect(label.left).toBeGreaterThanOrEqual(8)
      expect(label.top).toBeGreaterThanOrEqual(8)
      expect(label.left + label.width).toBeLessThanOrEqual(432)
      expect(label.top + label.height).toBeLessThanOrEqual(302)
      for (const other of labels) {
        if (label.id === other.id) continue
        expect(
          label.left >= other.left + other.width ||
            label.left + label.width <= other.left ||
            label.top >= other.top + other.height ||
            label.top + label.height <= other.top
        ).toBe(true)
      }
    }
  })

  it('reveals crowded cities when zooming without changing marker coordinates or text size', () => {
    const candidates = Array.from({ length: 8 }, (_, index) => ({
      id: `city-${index}`,
      x: 500 + index * 5,
      y: 150,
      width: 140,
      priority: 8 - index,
    }))
    const canvas = { width: 600, height: 300 }
    const world = placeRequestOriginLabels(
      candidates,
      { x: 0, y: 0, width: 1000, height: 500 },
      canvas
    )
    const detail = placeRequestOriginLabels(
      candidates,
      { x: 495, y: 135, width: 50, height: 25 },
      canvas
    )
    expect(detail.length).toBeGreaterThan(world.length)
    expect(detail.every((label) => label.width === 140)).toBe(true)
    expect(candidates[0]).toMatchObject({ x: 500, y: 150 })
  })

  it('keeps complete ingress chains through shared relays and exposes every branch and cycle without counting sync links', () => {
    const topology: RequestOriginTopology = {
      nodes: [
        'domestic',
        'us',
        'frp',
        'home',
        'branch',
        'loop-a',
        'loop-b',
      ].map((id) => ({
        id,
        name: id,
        kind: id === 'domestic' || id === 'us' ? 'ingress' : 'relay',
        hosts: [],
        nodeId: '',
        locationMode: 'logical',
      })),
      edges: [
        {
          id: 'dom-frp',
          source: 'domestic',
          target: 'frp',
          kind: 'forward',
          label: '',
        },
        {
          id: 'us-frp',
          source: 'us',
          target: 'frp',
          kind: 'forward',
          label: '',
        },
        {
          id: 'frp-home',
          source: 'frp',
          target: 'home',
          kind: 'forward',
          label: '',
        },
        {
          id: 'sync',
          source: 'home',
          target: 'us',
          kind: 'config_sync',
          label: '',
        },
      ],
    }
    expect(
      buildRequestOriginForwardPaths(topology).map((path) => path.nodes)
    ).toEqual([
      ['domestic', 'frp', 'home'],
      ['us', 'frp', 'home'],
    ])
    topology.edges.push(
      {
        id: 'frp-branch',
        source: 'frp',
        target: 'branch',
        kind: 'forward',
        label: '',
      },
      {
        id: 'cycle-a',
        source: 'loop-a',
        target: 'loop-b',
        kind: 'forward',
        label: '',
      },
      {
        id: 'cycle-b',
        source: 'loop-b',
        target: 'loop-a',
        kind: 'forward',
        label: '',
      }
    )
    const paths = buildRequestOriginForwardPaths(topology)
    expect(paths.slice(0, 2).map((path) => path.nodes)).toEqual([
      ['domestic', 'frp'],
      ['us', 'frp'],
    ])
    expect(paths.find((path) => path.nodes[0] === 'loop-a')?.nodes).toEqual([
      'loop-a',
      'loop-b',
      'loop-a',
    ])
    expect(new Set(paths.flatMap((path) => path.edges))).toEqual(
      new Set(
        topology.edges
          .filter((edge) => edge.kind === 'forward')
          .map((edge) => edge.id)
      )
    )
    expect(paths.length).toBeLessThanOrEqual(topology.edges.length)
  })

  it.each([
    { width: 300, height: 300 },
    { width: 1200, height: 400 },
  ])(
    'fits the whole sphere in a $width by $height view at minimum zoom',
    (size) => {
      const globe = globeProjection(zoomGlobe(PACIFIC_VIEW, size, 0.001), size)
      expect(globe.cx - globe.radius).toBeGreaterThan(0)
      expect(globe.cx + globe.radius).toBeLessThan(size.width)
      expect(globe.cy - globe.radius).toBeGreaterThan(0)
      expect(globe.cy + globe.radius).toBeLessThan(size.height)
    }
  )
})
