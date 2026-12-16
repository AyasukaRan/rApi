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
  buildRequestOriginForwardPaths,
  calculateRequestOriginLayout,
  clampRequestOriginViewport,
  createRequestOriginRoute,
  createRequestOriginPulseRoute,
  placeRequestOriginLabels,
  projectRequestOrigin,
  zoomRequestOriginViewport,
} from '../request-origin-layout'
import type { RequestOriginTopology } from '../request-origin-topology'

describe('request origin map layout', () => {
  const destination = { longitude: 110.779997, latitude: 32.570039 }
  it('projects sources onto the Asia-centered world geometry with wrapped longitudes', () => {
    expect(projectRequestOrigin({ longitude: -70, latitude: 90 })).toEqual({
      x: 0,
      y: 0,
    })
    expect(projectRequestOrigin({ longitude: 110, latitude: 0 })).toEqual({
      x: 500,
      y: 250,
    })
    const westCoast = projectRequestOrigin({
      longitude: -122.3996,
      latitude: 37.784263,
    })
    expect(westCoast.x).toBeCloseTo(854.4456, 4)
    expect(westCoast.y).toBeCloseTo(145.0437, 4)
    const gateway = projectRequestOrigin(destination)
    expect(gateway.x).toBeCloseTo(502.1667, 4)
    expect(gateway.y).toBeCloseTo(159.5277, 4)
  })

  it('zooms to China when every source is domestic and keeps the gateway visible', () => {
    const layout = calculateRequestOriginLayout(
      ['CN', 'HK', 'MO', 'TW'].map((country_code) => ({ country_code }))
    )
    expect(layout.mode).toBe('china')
    expect(layout.width).toBeLessThan(1000)
    expect(layout.scale).toBeLessThan(1)
    const [left, top, width, height] = layout.viewBox.split(' ').map(Number)
    for (const point of [
      { longitude: 70, latitude: 56 },
      { longitude: 138, latitude: 15 },
      destination,
    ]) {
      const position = projectRequestOrigin(point)
      expect(position.x).toBeGreaterThan(left)
      expect(position.x).toBeLessThan(left + width)
      expect(position.y).toBeGreaterThan(top)
      expect(position.y).toBeLessThan(top + height)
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
      expect(layout.viewBox).toBe('0 0 1000 500')
      expect(layout.scale).toBe(1)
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
      const route = createRequestOriginRoute(point, destination)
      expect(route).not.toBeNull()
      if (!route) throw new Error('Expected a route to Shiyan')
      const coordinates = route
        .split(/[MQ\s]+/)
        .filter(Boolean)
        .map(Number)
      expect(coordinates.every(Number.isFinite)).toBe(true)
      const source = projectRequestOrigin(point)
      const gateway = projectRequestOrigin(destination)
      expect(coordinates.slice(0, 2)).toEqual([source.x, source.y])
      expect(coordinates.slice(-2)).toEqual([gateway.x, gateway.y])
      expect(coordinates[3]).toBeLessThan(Math.min(source.y, gateway.y))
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
    const flight = createRequestOriginPulseRoute(source, host, topology)
    const arrival = projectRequestOrigin(processor)
    expect(flight?.arrival).toEqual(arrival)
    expect(flight?.path.match(/Q/g)).toHaveLength(2)
    expect(flight?.path.endsWith(`${arrival.x} ${arrival.y}`)).toBe(true)
    const parallel = [0, 12, -12].map((offset) =>
      createRequestOriginPulseRoute(source, host, topology, offset)
    )
    expect(new Set(parallel.map((route) => route?.path)).size).toBe(3)
    for (const route of parallel) {
      expect(route?.arrival).toEqual(arrival)
      expect(route?.path.split(' Q ')[0]).toBe(flight?.path.split(' Q ')[0])
      expect(route?.path.endsWith(`${arrival.x} ${arrival.y}`)).toBe(true)
    }
    const unknown = createRequestOriginPulseRoute(
      source,
      { ...host, host: 'other.example.com' },
      topology
    )
    expect(unknown?.arrival).toEqual(projectRequestOrigin(host.location))
    expect(
      createRequestOriginPulseRoute(
        source,
        host,
        { nodes: [], edges: [] },
        0,
        'unconfigured-processor'
      )?.arrival
    ).toEqual(projectRequestOrigin(host.location))

    const unmapped = { ...host, status: 'unmapped' as const }
    expect(createRequestOriginPulseRoute(source, unmapped, topology)).toBeNull()
    topology.nodes[0].locationMode = 'manual'
    topology.nodes[0].location = host.location
    expect(
      createRequestOriginPulseRoute(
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
      createRequestOriginPulseRoute(source, host, topology, 0, 'home')?.arrival
    ).toEqual(arrival)
    expect(
      createRequestOriginPulseRoute(source, host, topology, 0, 'satellite')
        ?.arrival
    ).toEqual(projectRequestOrigin(secondProcessor))
    expect(
      createRequestOriginPulseRoute(source, host, topology, 0, 'unknown')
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
      createRequestOriginPulseRoute(source, host, topology)?.arrival
    ).toEqual(projectRequestOrigin(host.location))
    expect(
      createRequestOriginPulseRoute(source, host, topology, 0, 'home')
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
      createRequestOriginPulseRoute(source, host, topology, 0, 'home')
    ).toBeNull()
    topology.nodes[0].locationMode = 'logical'
    expect(createRequestOriginPulseRoute(source, host, topology)).toBeNull()
    expect(
      createRequestOriginPulseRoute(
        source,
        { ...host, location: undefined },
        { nodes: [], edges: [] }
      )
    ).toBeNull()
  })

  it('separates parallel vertical routes without moving their geographic endpoints', () => {
    const source = { ...destination, latitude: 40 }
    const paths = [12, -12].map((offset) =>
      createRequestOriginRoute(source, destination, 'above', offset)
    )
    const controls = paths.map((path) => path?.split(' Q ')[1].split(' ')[0])
    expect(new Set(controls).size).toBe(2)
    for (const path of paths) {
      const origin = projectRequestOrigin(source)
      const target = projectRequestOrigin(destination)
      expect(path?.startsWith(`M ${origin.x} ${origin.y} Q `)).toBe(true)
      expect(path?.endsWith(`${target.x} ${target.y}`)).toBe(true)
    }
  })

  it('omits a flight when the source is already at the gateway', () => {
    expect(createRequestOriginRoute(destination, destination)).toBeNull()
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
    expect(createRequestOriginRoute(source, us)).toMatch(
      new RegExp(`${target.x} ${target.y}$`)
    )
  })

  it('keeps the wheel anchor fixed while bounding zoom from city detail to the whole world', () => {
    const viewport = { x: 300, y: 80, width: 300, height: 150 }
    const zoomed = zoomRequestOriginViewport(viewport, 0.5, {
      x: 0.75,
      y: 0.25,
    })
    expect(zoomed.x + zoomed.width * 0.75).toBe(525)
    expect(zoomed.y + zoomed.height * 0.25).toBe(117.5)
    expect(zoomRequestOriginViewport(viewport, 100)).toEqual({
      x: 0,
      y: 0,
      width: 1000,
      height: 500,
    })
    expect(zoomRequestOriginViewport(viewport, 0.001).width).toBe(40)
  })

  it('keeps a dragged viewport inside the world boundaries', () => {
    expect(
      clampRequestOriginViewport({ x: -100, y: 480, width: 300, height: 150 })
    ).toEqual({ x: 0, y: 350, width: 300, height: 150 })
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
    {
      viewport: { x: 300, y: 80, width: 300, height: 100 },
      expected: { x: -250, y: 0, width: 1500, height: 500 },
    },
    {
      viewport: { x: 300, y: 80, width: 200, height: 200 },
      expected: { x: 0, y: -250, width: 1000, height: 1000 },
    },
  ])(
    'fits the whole world in a non-2:1 viewport without cropping an axis',
    ({ viewport, expected }) => {
      expect(zoomRequestOriginViewport(viewport, 100)).toEqual(expected)
      expect(
        clampRequestOriginViewport({ ...expected, x: -999, y: 999 })
      ).toEqual(expected)
    }
  )
})
