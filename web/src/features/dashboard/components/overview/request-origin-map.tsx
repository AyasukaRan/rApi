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
  Globe2,
  Info,
  MapPin,
  Minus,
  Pause,
  Play,
  Plus,
  RefreshCw,
  Orbit,
  Scan,
} from 'lucide-react'
import { Fragment, useId, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'

import { EmptyState } from '@/components/empty-state'
import { ErrorState } from '@/components/error-state'
import { Button } from '@/components/ui/button'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip'
import { useMediaQuery } from '@/hooks/use-media-query'
import { toIntlLocale } from '@/i18n/languages'
import { formatCompactNumber, formatNumber, formatPercent } from '@/lib/format'
import { cn } from '@/lib/utils'

import { useOriginGlobe } from '../../hooks/use-origin-globe'
import { useRequestOriginTopology } from '../../hooks/use-request-origin-topology'
import {
  useRequestOrigins,
  type RequestOriginPulse,
  type RequestOriginSyncPulse,
} from '../../hooks/use-request-origins'
import {
  focusGlobe,
  globeRoute,
  globeProjection,
  MIN_ZOOM,
  MAX_ZOOM,
} from '../../lib/request-origin-globe'
import {
  calculateRequestOriginLayout,
  createRequestOriginPulseRoute,
  placeRequestOriginLabels,
  requestOriginWaypoints,
} from '../../lib/request-origin-layout'
import {
  requestOriginCityName,
  requestOriginRegionName,
  REQUEST_ORIGIN_NAMES_ATTRIBUTION,
} from '../../lib/request-origin-names'
import type { RequestOriginTopology } from '../../lib/request-origin-topology'
import type {
  RequestOriginDestination,
  RequestOriginLocation,
  RequestOriginPoint,
  RequestOriginRoute,
  RequestOriginsParams,
} from '../../lib/request-origins-api'
import { PanelWrapper } from '../ui/panel-wrapper'
import { RequestOriginEarth } from './request-origin-earth'
import {
  RequestOriginSyncLayer,
  RequestOriginSyncSummary,
} from './request-origin-sync-layer'
import { RequestOriginTopologyEditor } from './request-origin-topology-editor'

import '@/styles/request-origin-map.css'

function countryName(
  point: RequestOriginLocation,
  names: Intl.DisplayNames
): string {
  if (!/^[A-Z]{2}$/.test(point.country_code)) return point.country
  return names.of(point.country_code) || point.country
}

function locationName(
  point: RequestOriginLocation,
  names: Intl.DisplayNames,
  language = 'en'
): string {
  return [
    ...new Set(
      [
        requestOriginCityName(point, language),
        requestOriginRegionName(point, language),
        countryName(point, names),
      ].filter(Boolean)
    ),
  ].join(', ')
}

type MapLayer = 'all' | 'requests' | 'sync'

function OriginMapCanvas(props: {
  points: RequestOriginPoint[]
  destinations: RequestOriginDestination[]
  pulses: RequestOriginPulse[]
  syncPulses: RequestOriginSyncPulse[]
  syncPrimaryNodeId: string
  selected?: string
  onSelect: (id?: string) => void
  layer: MapLayer
  routes?: RequestOriginRoute[]
  paused: boolean
  reducedMotion: boolean
  hasInternationalActivity: boolean
  topology: RequestOriginTopology
}) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const language = i18n.resolvedLanguage || i18n.language
  const countryNames = useMemo(
    () => new Intl.DisplayNames([locale ?? 'en'], { type: 'region' }),
    [locale]
  )
  const gridId = useId()
  const layout = useMemo(
    () =>
      calculateRequestOriginLayout(
        props.hasInternationalActivity ? [] : props.points,
        [
          ...props.destinations.flatMap((destination) =>
            destination.location ? [destination.location] : []
          ),
          ...props.topology.nodes.flatMap((node) =>
            node.location ? [node.location] : []
          ),
        ]
      ),
    [
      props.points,
      props.destinations,
      props.hasInternationalActivity,
      props.topology.nodes,
    ]
  )
  const syncOnly = props.layer === 'sync'
  const points = useMemo(
    () => (syncOnly ? [] : props.points.slice(0, 500)),
    [syncOnly, props.points]
  )
  const destinations = useMemo(
    () => new Map(props.destinations.map((d) => [d.destination_id, d])),
    [props.destinations]
  )
  const selected = points.find((p) => p.location_id === props.selected)
  const selectedPaths = useMemo(() => {
    if (!selected) return []
    const paths = []
    for (const route of props.routes ?? []) {
      if (
        route.source_location_id !== selected.location_id ||
        route.count <= 0
      ) {
        continue
      }
      const destination = destinations.get(route.destination_id)
      if (!destination) continue
      const waypoints = requestOriginWaypoints(
        selected,
        destination,
        props.topology,
        route.node_id
      )
      if (waypoints) {
        paths.push({
          key: JSON.stringify([
            route.source_location_id,
            route.destination_id,
            route.node_id,
          ]),
          waypoints,
          destinationId: destination.destination_id,
        })
      }
    }
    return paths
  }, [selected, props.routes, destinations, props.topology])
  const auto = useMemo(() => {
    const first = points[0]
    if (first && layout.mode === 'world' && !props.hasInternationalActivity) {
      const projection = globeProjection(layout.camera, {
        width: 1000,
        height: 500,
      })
      if (!points.some((p) => projection.project(p).visible)) {
        return {
          ...layout.camera,
          longitude: first.longitude,
          latitude: first.latitude,
          horizon: 0,
        }
      }
    }
    return layout.camera
  }, [points, props.hasInternationalActivity, layout])
  const focus = useMemo(() => {
    if (!selected) return undefined
    const locations = new Set(selectedPaths.flatMap((path) => path.waypoints))
    locations.add(selected)
    return focusGlobe([...locations])
  }, [selected, selectedPaths])
  const nav = useOriginGlobe({
    automatic: auto,
    focus,
    selected: selected?.location_id,
    layer: props.layer,
    paused: props.paused,
    reducedMotion: props.reducedMotion,
    clearSelection: () => props.onSelect(undefined),
  })
  const { globe } = nav
  const canvasSize = { width: globe.width, height: globe.height }
  const viewport = { ...canvasSize, x: 0, y: 0 }
  // Reuse translated marker text while dragging or rotating the globe.
  const markers = useMemo(() => {
    const syncIds = new Set(
      props.topology.edges.flatMap((edge) =>
        edge.kind === 'forward' ? [] : [edge.source, edge.target]
      )
    )
    const topologyByHost = new Map(
      props.topology.nodes.flatMap((node) =>
        node.hosts.map((host) => [host.trim().toLowerCase(), node] as const)
      )
    )
    const selectedHosts = new Set(
      selectedPaths.map((path) => path.destinationId)
    )
    const selectedPositions = new Set(
      selectedPaths.flatMap((path) => path.waypoints.slice(1))
    )
    const visibleDestinations = syncOnly
      ? []
      : props.destinations.filter(
          (d) => !selected || selectedHosts.has(d.destination_id)
        )
    const visibleHosts = new Set(
      visibleDestinations
        .filter((d) => d.location)
        .map((d) => d.host.trim().toLowerCase())
    )
    const visiblePoints = selected ? [selected] : points
    const candidates = [
      ...visiblePoints.map((point, index) => {
        const location = locationName(point, countryNames, language)
        return {
          id: `source:${point.location_id}`,
          location: point,
          name:
            requestOriginCityName(point, language) ||
            requestOriginRegionName(point, language) ||
            countryName(point, countryNames),
          count: point.count,
          title: `${location} · ${point.city || point.region} · ${formatNumber(point.count, locale)}`,
          aria: `${location} · ${t('{{count}} request records', { count: point.count })}`,
          priority: (index < 2 ? 4e12 : 0) + Math.min(point.count, 1e11),
          kind: 'source' as const,
        }
      }),
      ...visibleDestinations.flatMap((destination) => {
        if (!destination.location || destination.status !== 'located') return []
        let locationSource = t('Host IP location')
        if (destination.location_source === 'dns') {
          locationSource = t('Current DNS location (approximate)')
        }
        if (destination.location_source === 'override') {
          locationSource = t('Configured location IP')
        }
        if (
          topologyByHost.get(destination.host.trim().toLowerCase())
            ?.locationMode === 'manual'
        ) {
          locationSource = t('Configured coordinates')
        }
        const name = destination.display_name || destination.host
        return [
          {
            id: `destination:${destination.destination_id}`,
            destinationId: destination.destination_id,
            location: destination.location,
            name,
            count: destination.count,
            title: `${name} · ${destination.host} · ${locationName(destination.location, countryNames, language)} · ${destination.location.city || destination.location.region} · ${locationSource} · ${t('{{count}} request records', { count: destination.count })}`,
            priority: 2e12 + Math.min(destination.count, 1e11),
            kind: 'destination' as const,
          },
        ]
      }),
      ...props.topology.nodes.flatMap((node) => {
        if (
          !node.location ||
          (syncOnly && !syncIds.has(node.id)) ||
          (selected && !selectedPositions.has(node.location)) ||
          node.hosts.some((host) => visibleHosts.has(host.trim().toLowerCase()))
        ) {
          return []
        }
        return [
          {
            id: `node:${node.id}`,
            nodeId: node.id,
            location: node.location,
            name: node.name,
            count: undefined,
            title: `${node.name} · ${node.nodeId || node.hosts.join(', ')} · ${locationName(node.location, countryNames, language)}`,
            priority: { processor: 3e12, ingress: 2e12, relay: 1e12 }[
              node.kind
            ],
            kind: node.kind,
          },
        ]
      }),
    ]
    return candidates.map((candidate) => {
      const characters = [...candidate.name]
      const text =
        characters.length > 32
          ? `${characters.slice(0, 31).join('')}…`
          : candidate.name
      const compact =
        candidate.count === undefined
          ? ''
          : ` · ${formatCompactNumber(candidate.count, locale, { notation: 'si' })}`
      const width = [...text].reduce(
        (sum, character) => sum + (character.charCodeAt(0) > 255 ? 12 : 7.5),
        16
      )
      return { ...candidate, text, width, compact }
    })
  }, [
    props.topology,
    props.destinations,
    selectedPaths,
    syncOnly,
    selected,
    points,
    countryNames,
    language,
    locale,
    t,
  ])
  const { flights, activityLabels } = useMemo(() => {
    const routes = new Map<string, RequestOriginPulse>()
    const counts = new Map<string, number>()
    const activityLabels = new Map<string, string>()
    if (syncOnly) return { flights: routes, activityLabels }
    // Batches expire independently. Keep the route key stable while newer
    // batches arrive so the moving dots never restart at the source.
    for (const point of props.pulses) {
      if (selected && point.location_id !== selected.location_id) continue
      const destination = point.destination
        ? (destinations.get(point.destination.destination_id) ??
          point.destination)
        : undefined
      // Different ingress names can describe the same physical route. Give
      // that route one set of lanes, keeping real intermediate hops distinct.
      const hops = destination
        ? requestOriginWaypoints(
            point,
            destination,
            props.topology,
            point.node_id
          )
        : null
      const key = JSON.stringify([
        point.location_id,
        hops?.map(({ latitude, longitude }) => [latitude, longitude]) ?? null,
      ])
      const count = (routes.get(key)?.count ?? 0) + point.count
      routes.set(key, { ...point, destination, count })
      counts.set(
        point.location_id,
        (counts.get(point.location_id) ?? 0) + point.count
      )
    }
    for (const [id, count] of counts) {
      if (count > 1) {
        activityLabels.set(`source:${id}`, ` ×${formatNumber(count, locale)}`)
      }
    }
    return { flights: routes, activityLabels }
  }, [syncOnly, props.pulses, props.topology, selected, destinations, locale])
  const visible = markers.flatMap((marker) => {
    const { x, y, visible } = globe.project(marker.location)
    if (
      !visible ||
      x < -12 ||
      y < -12 ||
      x > globe.width + 12 ||
      y > globe.height + 12
    ) {
      return []
    }
    const recent = activityLabels.get(marker.id) ?? ''
    return [
      {
        ...marker,
        x,
        y,
        text: marker.text + recent,
        width: marker.width + recent.length * 8,
      },
    ]
  })
  const labelById = new Map(visible.map((label) => [label.id, label]))
  const labels = placeRequestOriginLabels(visible, viewport, canvasSize)
  const select = (id: string) =>
    props.onSelect(id === props.selected ? undefined : id)
  return (
    <>
      <RequestOriginEarth globe={globe} />
      <svg
        {...nav.events}
        viewBox={`0 0 ${globe.width} ${globe.height}`}
        data-origin-map-mode={layout.mode}
        data-origin-map-view={nav.manual ? 'manual' : 'auto'}
        data-origin-map-camera={`${globe.camera.longitude} ${globe.camera.latitude} ${globe.camera.zoom}`}
        className={cn(
          'origin-world-map absolute inset-0 size-full',
          nav.dragging && 'origin-map-dragging'
        )}
        role='group'
        tabIndex={0}
        aria-label={
          layout.mode === 'china'
            ? t('Request origin China map')
            : t('Request origin world map')
        }
      >
        {selectedPaths.map(({ key, waypoints }) => {
          const path = globeRoute(globe, waypoints)
          return path ? (
            <path
              key={key}
              data-origin-selected-route=''
              className='origin-map-selected-route'
              d={path}
              aria-hidden='true'
            />
          ) : null
        })}
        {!selected && props.layer !== 'requests' && (
          <RequestOriginSyncLayer
            topology={props.topology}
            primaryNodeId={props.syncPrimaryNodeId}
            pulses={props.syncPulses}
            globe={globe}
            reducedMotion={props.reducedMotion}
          />
        )}
        {Array.from(flights, ([key, point]) => {
          if (point.expires_at <= Date.now()) return null
          const source = globe.project(point)
          const flight = point.destination
            ? createRequestOriginPulseRoute(
                globe,
                point,
                point.destination,
                props.topology,
                point.count,
                point.node_id
              )
            : null
          if (!flight && (!source.visible || props.reducedMotion)) return null
          const lifetime = point.expires_at - point.started_at
          return (
            <g
              key={key}
              data-origin-pulse={point.pulse_id}
              data-origin-count={point.count}
              aria-hidden='true'
              className='origin-map-activity'
            >
              {flight ? (
                flight.lanes.map(({ path, offset, phase }) => (
                  <Fragment key={offset}>
                    <path
                      d={path}
                      vectorEffect='non-scaling-stroke'
                      strokeDasharray='none'
                      data-origin-live-route={point.pulse_id}
                      className='origin-map-live-line'
                    />
                    {!props.reducedMotion && (
                      <circle
                        r='1.9'
                        data-origin-dots=''
                        className='origin-map-request-dots'
                        style={{
                          offsetPath: `path("${path}")`,
                          // Each new dot leaves the source and reaches the
                          // processor before its three-second pulse expires.
                          animationDuration: `${lifetime * 0.64}ms`,
                          animationDelay: `${phase * lifetime * 0.3}ms`,
                        }}
                      />
                    )}
                  </Fragment>
                ))
              ) : (
                <circle
                  cx={source.x}
                  cy={source.y}
                  r='8'
                  className='origin-map-pulse'
                />
              )}
            </g>
          )
        })}
        {visible.map((marker) => {
          const { x, y } = marker
          const transform = `translate(${x} ${y})`
          if (marker.kind !== 'source') {
            const destination = marker.kind === 'destination'
            return (
              <g
                key={marker.id}
                data-origin-destination={
                  destination ? marker.destinationId : undefined
                }
                data-topology-node={destination ? undefined : marker.nodeId}
                transform={transform}
                className={
                  destination
                    ? 'origin-map-gateway'
                    : 'origin-map-topology-node'
                }
                aria-label={marker.name}
              >
                <title>{marker.title}</title>
                {destination || marker.kind === 'processor' ? (
                  <>
                    <circle r='6' className='origin-map-gateway-ring' />
                    <circle r='3.5' className='origin-map-dot' />
                  </>
                ) : (
                  <path d='M0 -5 L5 0 L0 5 L-5 0 Z' />
                )}
              </g>
            )
          }
          const point = marker.location
          const active = point.location_id === props.selected
          return (
            <g
              key={marker.id}
              data-origin-location={point.location_id}
              transform={transform}
              role='button'
              tabIndex={0}
              aria-label={marker.aria}
              aria-pressed={active}
              className='origin-map-marker outline-none'
              onClick={() => select(point.location_id)}
              onKeyDown={(event) => {
                if (event.key === 'Enter' || event.key === ' ') {
                  event.preventDefault()
                  select(point.location_id)
                }
              }}
            >
              <title>{marker.title}</title>
              <circle r='12' fill='transparent' />
              <circle
                r='7'
                className={cn(
                  'origin-map-halo',
                  active && 'origin-map-halo-selected'
                )}
              />
              <circle r='3.5' className='origin-map-dot' />
              <circle r='10' className='origin-map-focus' />
            </g>
          )
        })}
        <g className='origin-map-labels'>
          {labels.map((placement, index) => {
            const label = labelById.get(placement.id)
            if (!label) return null
            return (
              <g
                key={placement.id}
                data-origin-label={placement.id}
                data-label-box={`${placement.left},${placement.top},${placement.width},${placement.height}`}
                transform={`translate(${placement.x} ${placement.y})`}
                onClick={
                  label.kind === 'source'
                    ? () => select(placement.id.slice(7))
                    : undefined
                }
                onPointerDown={(event) => event.stopPropagation()}
                className={cn(
                  'origin-map-label',
                  label.kind === 'source' && 'origin-map-source-label'
                )}
              >
                <title>
                  {label.title}
                  {label.compact}
                </title>
                <rect
                  x={-placement.width / 2}
                  y={-placement.height / 2}
                  width={placement.width}
                  height={placement.height}
                  rx='4'
                />
                <clipPath id={`${gridId}-label-${index}`}>
                  <rect
                    x={-placement.width / 2 + 6}
                    y={-placement.height / 2}
                    width={Math.max(0, placement.width - 12)}
                    height={placement.height}
                  />
                </clipPath>
                <text
                  textAnchor='middle'
                  dominantBaseline='central'
                  fontSize='12'
                  clipPath={`url(#${gridId}-label-${index})`}
                  className={
                    label.kind === 'source'
                      ? 'origin-map-location-label'
                      : 'origin-map-gateway-label'
                  }
                >
                  {label.text}
                </text>
              </g>
            )
          })}
        </g>
      </svg>
      <div className='origin-globe-key text-muted-foreground pointer-events-none absolute bottom-3.5 left-2 flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px]'>
        {syncOnly ? (
          (['config', 'logs', 'traces'] as const).map((kind) => (
            <span
              key={kind}
              className={cn(
                'inline-flex items-center gap-1.5',
                `origin-map-sync-${kind}`
              )}
            >
              <span className='origin-map-sync-swatch inline-block h-px w-3' />
              {
                {
                  config: t('Configuration sync'),
                  logs: t('Model Logs'),
                  traces: t('Request Trace'),
                }[kind]
              }
            </span>
          ))
        ) : (
          <>
            <span className='inline-flex items-center gap-1.5'>
              <span className='origin-globe-source size-1.5 rounded-full' />
              {t('Source')}
            </span>
            <span className='inline-flex items-center gap-1.5'>
              <span className='size-2 rounded-full border border-current' />
              {t('Node')}
            </span>
          </>
        )}
      </div>
      <div
        className='bg-card/95 absolute right-2 bottom-2 flex items-center gap-0.5 rounded-lg border p-0.5 shadow-sm'
        role='group'
        aria-label={t('Zoom')}
      >
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                variant='ghost'
                size='icon-sm'
                aria-label={t('Rotate globe')}
                aria-pressed={nav.spinning}
                disabled={props.reducedMotion || props.paused}
                onClick={nav.toggleSpin}
              />
            }
          >
            <Orbit className='size-4' />
          </TooltipTrigger>
          <TooltipContent>{t('Rotate globe')}</TooltipContent>
        </Tooltip>
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                variant='ghost'
                size='icon'
                aria-label={t('Zoom in')}
                disabled={globe.camera.zoom >= MAX_ZOOM}
                onClick={() => nav.zoom(1.28)}
              />
            }
          >
            <Plus className='size-4' />
          </TooltipTrigger>
          <TooltipContent>{t('Zoom in')}</TooltipContent>
        </Tooltip>
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                variant='ghost'
                size='icon'
                aria-label={t('Zoom out')}
                disabled={globe.camera.zoom <= MIN_ZOOM}
                onClick={() => nav.zoom(1 / 1.28)}
              />
            }
          >
            <Minus className='size-4' />
          </TooltipTrigger>
          <TooltipContent>{t('Zoom out')}</TooltipContent>
        </Tooltip>
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                variant='ghost'
                size='icon'
                aria-label={t('Reset view')}
                disabled={!nav.manual && !nav.spinning && !selected}
                onClick={nav.reset}
              />
            }
          >
            <Scan className='size-3.5' />
          </TooltipTrigger>
          <TooltipContent>{t('Reset view')}</TooltipContent>
        </Tooltip>
      </div>
    </>
  )
}

export function RequestOriginMap(props: {
  params?: RequestOriginsParams
  hours?: number
}) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const language = i18n.resolvedLanguage || i18n.language
  const countryNames = useMemo(
    () => new Intl.DisplayNames([locale ?? 'en'], { type: 'region' }),
    [locale]
  )
  const listTitle = useId()
  const [paused, setPaused] = useState(false)
  const [layer, setLayer] = useState<MapLayer>('all')
  const [selectedId, setSelectedId] = useState<string>()
  const {
    topology,
    setTopology,
    writable,
    query: topologyQuery,
  } = useRequestOriginTopology()
  const reducedMotion = useMediaQuery('(prefers-reduced-motion: reduce)')
  const {
    query,
    status,
    pulses,
    live,
    isAdmin,
    hasInternationalActivity,
    destinations,
    syncNodes,
    syncPulses,
    syncPrimaryNodeId,
    syncEmittedAt,
    syncStatus,
  } = useRequestOrigins({
    params: props.params,
    hours: props.hours ?? 24,
    paused,
  })
  const activeLayer = isAdmin && live ? layer : 'all'
  const ingressNodes = useMemo(() => {
    const nodes = new Map<string, RequestOriginTopology['nodes'][number]>()
    for (const node of topology.nodes) {
      for (const host of node.hosts) nodes.set(host.trim().toLowerCase(), node)
    }
    return nodes
  }, [topology.nodes])
  const mapDestinations = useMemo(
    () =>
      destinations.map((destination) => {
        const node = ingressNodes.get(destination.host.trim().toLowerCase())
        if (!node) return destination
        if (node.locationMode === 'logical') {
          return {
            ...destination,
            display_name: node.name,
            location: undefined,
            status: 'unmapped' as const,
          }
        }
        if (node.locationMode === 'manual' && node.location) {
          return {
            ...destination,
            display_name: node.name,
            location: node.location,
            location_source: 'override' as const,
            status: 'located' as const,
          }
        }
        return { ...destination, display_name: node.name }
      }),
    [destinations, ingressNodes]
  )
  const mapTopology = useMemo(
    () => ({
      edges: topology.edges,
      nodes: topology.nodes.map((node) => {
        if (node.locationMode === 'logical') {
          return { ...node, location: undefined }
        }
        if (node.locationMode === 'manual') return node
        const destination = mapDestinations.find((entry) =>
          node.hosts.some(
            (host) =>
              host.trim().toLowerCase() === entry.host.trim().toLowerCase()
          )
        )
        return { ...node, location: destination?.location }
      }),
    }),
    [topology, mapDestinations]
  )
  const data = query.data
  const points = useMemo(
    () => [...(data?.points ?? [])].sort((a, b) => b.count - a.count),
    [data?.points]
  )
  const countries = useMemo(
    () =>
      new Set(points.map((point) => point.country_code).filter(Boolean)).size,
    [points]
  )
  const selected = points.find((point) => point.location_id === selectedId)
  let statusLabel = t('Connecting')
  if (status === 'live') statusLabel = t('Live')
  if (status === 'reconnecting') statusLabel = t('Reconnecting')
  if (status === 'paused') statusLabel = t('Paused')
  if (status === 'history') statusLabel = t('Historical range')

  return (
    <PanelWrapper
      title={
        <span className='flex items-center gap-2'>
          <Globe2 className='text-muted-foreground size-4' aria-hidden='true' />
          {t('Request origins')}
        </span>
      }
      loading={query.isPending}
      height='h-72'
      contentClassName='p-0 sm:p-0'
      headerActions={
        <div className='flex flex-wrap items-center gap-2'>
          {isAdmin && live && (
            <ToggleGroup
              size='sm'
              aria-label={t('Map layers')}
              value={[activeLayer]}
              onValueChange={([value]) => {
                if (
                  value === 'all' ||
                  value === 'requests' ||
                  value === 'sync'
                ) {
                  setSelectedId(undefined)
                  setLayer(value)
                }
              }}
            >
              <ToggleGroupItem value='all'>{t('All')}</ToggleGroupItem>
              <ToggleGroupItem value='requests'>{t('Request')}</ToggleGroupItem>
              <ToggleGroupItem value='sync'>{t('Sync')}</ToggleGroupItem>
            </ToggleGroup>
          )}
          {isAdmin && topologyQuery.data && (
            <RequestOriginTopologyEditor
              topology={topology}
              writable={writable}
              onChange={setTopology}
            />
          )}
          <Tooltip>
            <TooltipTrigger
              render={
                <Button
                  variant='ghost'
                  size='icon'
                  className='size-7'
                  aria-label={t('Details')}
                />
              }
            >
              <Info className='size-3.5' />
            </TooltipTrigger>
            <TooltipContent className='max-w-xs space-y-2'>
              <p>
                {props.params
                  ? t('Locations in the selected range')
                  : t('Request origins in the last {{hours}} hours', {
                      hours: props.hours ?? 24,
                    })}
              </p>
              <p>
                {t(
                  'Locations are approximate and may reflect a proxy or gateway.'
                )}{' '}
                {t('Routes show request direction only.')}
              </p>
              <p>
                {t(
                  'Select a city to see recorded routes. Moving dots show live transfers.'
                )}
              </p>
              {live && (
                <p>
                  {t(
                    '×N shows the request records received for this city in the last 3 seconds. At high volume, each line can represent several requests.'
                  )}
                </p>
              )}
              {isAdmin && (
                <p>
                  {t(
                    'Trace transfers show only the sending and receiving nodes.'
                  )}
                </p>
              )}
              {data?.truncated && (
                <p>
                  {t(
                    'Showing the latest {{count}} request records. Locations are approximate.',
                    { count: data.total }
                  )}
                </p>
              )}
              {points.length > 500 && (
                <p>
                  {t('Map shows the top {{count}} locations.', {
                    count: 500,
                  })}
                </p>
              )}
            </TooltipContent>
          </Tooltip>
          <span className='text-muted-foreground mr-1 max-w-40 truncate text-xs'>
            {isAdmin
              ? props.params?.username || t('All users')
              : t('Only mine')}
          </span>
          {(data?.geoip_available ||
            (isAdmin && topology.nodes.length > 0)) && (
            <span
              className='text-muted-foreground inline-flex shrink-0 items-center gap-1.5 text-xs whitespace-nowrap'
              role='status'
            >
              <span
                className={cn(
                  'size-1.5 rounded-full bg-muted-foreground/50',
                  status === 'live' && 'bg-success'
                )}
              />
              {statusLabel}
            </span>
          )}
          {live && (
            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    variant='ghost'
                    size='icon'
                    className='size-7'
                    aria-label={
                      paused ? t('Resume live map') : t('Pause live map')
                    }
                    onClick={() => setPaused(!paused)}
                  />
                }
              >
                {paused ? (
                  <Play className='size-3.5' />
                ) : (
                  <Pause className='size-3.5' />
                )}
              </TooltipTrigger>
              <TooltipContent>
                {paused ? t('Resume live map') : t('Pause live map')}
              </TooltipContent>
            </Tooltip>
          )}
          <Tooltip>
            <TooltipTrigger
              render={
                <Button
                  variant='ghost'
                  size='icon'
                  className='size-7'
                  aria-label={t('Refresh')}
                  disabled={query.isFetching}
                  onClick={() => {
                    void query.refetch()
                    if (isAdmin) void topologyQuery.refetch()
                  }}
                />
              }
            >
              <RefreshCw
                className={cn(
                  'size-3.5',
                  query.isFetching && 'motion-safe:animate-spin'
                )}
              />
            </TooltipTrigger>
            <TooltipContent>{t('Refresh')}</TooltipContent>
          </Tooltip>
        </div>
      }
    >
      {query.isError && !data ? (
        <ErrorState
          className='min-h-72'
          title={t('Failed to load request origins')}
          onRetry={() => void query.refetch()}
        />
      ) : (
        <>
          <div className='origin-globe-panel min-w-0'>
            <div className='relative min-w-0 px-3 pt-3 pb-2 sm:px-5'>
              <div className='relative z-10 mb-2 flex flex-wrap gap-x-6 gap-y-2 text-xs'>
                <span className='text-muted-foreground'>
                  {t('Request records')}{' '}
                  <strong
                    className='text-foreground ml-1.5 tabular-nums'
                    title={formatNumber(data?.total ?? 0, locale)}
                  >
                    {formatCompactNumber(data?.total ?? 0, locale, {
                      notation: 'si',
                    })}
                  </strong>
                </span>
                <span className='text-muted-foreground'>
                  {t('Located')}{' '}
                  <strong
                    className='text-foreground ml-1.5 tabular-nums'
                    title={formatNumber(data?.located ?? 0, locale)}
                  >
                    {formatCompactNumber(data?.located ?? 0, locale, {
                      notation: 'si',
                    })}
                  </strong>
                </span>
                <span className='text-muted-foreground'>
                  {t('Countries / regions')}{' '}
                  <strong className='text-foreground ml-1.5 tabular-nums'>
                    {formatCompactNumber(countries, locale, { notation: 'si' })}
                  </strong>
                </span>
                {isAdmin && (
                  <RequestOriginSyncSummary
                    topology={mapTopology}
                    primaryNodeId={syncPrimaryNodeId}
                    nodes={syncNodes}
                    emittedAt={syncEmittedAt}
                    status={syncStatus}
                  />
                )}
              </div>
              <div className='origin-globe-stage relative mx-auto w-full'>
                <OriginMapCanvas
                  points={points}
                  layer={activeLayer}
                  routes={data?.routes}
                  paused={paused}
                  destinations={mapDestinations}
                  pulses={pulses}
                  syncPulses={syncPulses}
                  syncPrimaryNodeId={syncPrimaryNodeId}
                  selected={selected?.location_id}
                  onSelect={setSelectedId}
                  reducedMotion={reducedMotion}
                  hasInternationalActivity={hasInternationalActivity}
                  topology={mapTopology}
                />
                {points.length === 0 && mapTopology.nodes.length === 0 && (
                  <div className='absolute inset-0 flex items-center justify-center'>
                    <div className='bg-card/90 mx-3 rounded-xl backdrop-blur-sm'>
                      <EmptyState
                        icon={MapPin}
                        className='min-h-0 px-4 py-4'
                        title={
                          data?.geoip_available
                            ? t('No located requests')
                            : t('GeoIP database unavailable')
                        }
                      />
                    </div>
                  </div>
                )}
              </div>
              {selected && (
                <div
                  className='flex min-h-8 items-center gap-2 px-1 text-xs'
                  aria-live='polite'
                >
                  <MapPin
                    className='text-primary size-3.5 shrink-0'
                    aria-hidden='true'
                  />
                  <span className='min-w-0 truncate'>
                    {locationName(selected, countryNames, language)}
                  </span>
                  <strong
                    className='ml-auto shrink-0 tabular-nums'
                    title={t('{{count}} request records', {
                      count: selected.count,
                    })}
                  >
                    {t('Request records')}{' '}
                    {formatCompactNumber(selected.count, locale, {
                      notation: 'si',
                    })}
                  </strong>
                </div>
              )}
            </div>
            <div className='min-w-0 px-2 pb-2 sm:px-4'>
              <h4 className='sr-only' id={listTitle}>
                {t('Top locations')}
              </h4>
              {points.length > 0 ? (
                <ol
                  aria-labelledby={listTitle}
                  className='origin-globe-locations'
                >
                  {points.slice(0, 7).map((point) => {
                    const isSelected =
                      selected?.location_id === point.location_id
                    return (
                      <li key={point.location_id} className='min-w-0'>
                        <Button
                          type='button'
                          variant='ghost'
                          className={cn(
                            'grid h-auto w-full min-w-0 grid-cols-1 justify-items-start gap-1 rounded-lg px-2 py-2 text-left sm:px-3',
                            isSelected && 'bg-accent'
                          )}
                          onClick={() => {
                            if (activeLayer === 'sync') setLayer('requests')
                            setSelectedId(
                              isSelected ? undefined : point.location_id
                            )
                          }}
                          title={[
                            locationName(point, countryNames, language),
                            point.city || point.region,
                            formatNumber(point.count, locale),
                          ]
                            .filter(Boolean)
                            .join(' · ')}
                          aria-pressed={isSelected}
                        >
                          <span className='text-muted-foreground max-w-full truncate text-xs font-normal'>
                            {requestOriginCityName(point, language) ||
                              requestOriginRegionName(point, language) ||
                              countryName(point, countryNames)}
                          </span>
                          <span className='flex w-full flex-wrap items-baseline gap-x-2 text-base font-medium tabular-nums'>
                            {formatCompactNumber(point.count, locale, {
                              notation: 'si',
                            })}
                            {data && data.located > 0 && (
                              <span className='text-muted-foreground text-[11px] font-normal'>
                                {formatPercent(
                                  (100 * point.count) / data.located
                                )}
                              </span>
                            )}
                          </span>
                        </Button>
                      </li>
                    )
                  })}
                </ol>
              ) : (
                <p className='text-muted-foreground py-3 text-xs'>
                  {t('No data available')}
                </p>
              )}
              {!!data && data.unmapped > 0 && (
                <div className='text-muted-foreground mt-3 space-y-1.5 border-t pt-3 text-xs'>
                  <div className='flex justify-between gap-2'>
                    <span>{t('Unlocated')}</span>
                    <span
                      className='tabular-nums'
                      title={formatNumber(data.unmapped, locale)}
                    >
                      {formatCompactNumber(data.unmapped, locale, {
                        notation: 'si',
                      })}
                    </span>
                  </div>
                  {data.private > 0 && (
                    <div className='flex justify-between gap-2'>
                      <span>{t('Private addresses')}</span>
                      <span
                        className='tabular-nums'
                        title={formatNumber(data.private, locale)}
                      >
                        {formatCompactNumber(data.private, locale, {
                          notation: 'si',
                        })}
                      </span>
                    </div>
                  )}
                </div>
              )}
            </div>
          </div>
          {query.isError && data && (
            <p className='px-4 pb-2 text-xs text-amber-600 dark:text-amber-400'>
              {t(
                'Live counts could not be refreshed. Showing the last snapshot.'
              )}
            </p>
          )}
          <div className='text-muted-foreground flex flex-wrap justify-end gap-3 px-4 py-2 text-[10px] sm:px-5'>
            <a
              href='https://www.naturalearthdata.com/about/terms-of-use/'
              target='_blank'
              rel='noreferrer'
              className='shrink-0 underline-offset-2 hover:underline'
            >
              Natural Earth 4.1.0
            </a>
            <a
              href='https://db-ip.com'
              target='_blank'
              rel='noreferrer'
              className='shrink-0 underline-offset-2 hover:underline'
            >
              IP Geolocation by DB-IP
            </a>
            <a
              href={REQUEST_ORIGIN_NAMES_ATTRIBUTION.url}
              target='_blank'
              rel='noreferrer'
              className='shrink-0 underline-offset-2 hover:underline'
            >
              {REQUEST_ORIGIN_NAMES_ATTRIBUTION.name}
            </a>
            <a
              href={REQUEST_ORIGIN_NAMES_ATTRIBUTION.license_url}
              target='_blank'
              rel='noreferrer'
              className='shrink-0 underline-offset-2 hover:underline'
            >
              {REQUEST_ORIGIN_NAMES_ATTRIBUTION.license}
            </a>
          </div>
        </>
      )}
    </PanelWrapper>
  )
}
