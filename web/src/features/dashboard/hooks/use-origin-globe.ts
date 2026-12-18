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
  useEffect,
  useEffectEvent,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
  type PointerEvent,
} from 'react'

import {
  globeProjection,
  turnGlobe,
  wrapLongitude,
  zoomGlobe,
  type GlobeCamera,
  type ScreenPoint,
} from '../lib/request-origin-globe'

type Gesture = {
  view: GlobeCamera
  start: ScreenPoint
  distance: number
  radius: number
}

export function useOriginGlobe(options: {
  automatic: GlobeCamera
  focus?: GlobeCamera
  selected?: string
  layer: string
  paused: boolean
  reducedMotion: boolean
  clearSelection: () => void
}) {
  const ref = useRef<SVGSVGElement>(null)
  const [size, setSize] = useState({ width: 1000, height: 500 })
  const [manual, setManual] = useState<GlobeCamera>()
  const [spinning, setSpinning] = useState(false)
  const [dragging, setDragging] = useState(false)
  const points = useRef(new Map<number, ScreenPoint>())
  const gesture = useRef<Gesture | null>(null)
  const animation = useRef(0)
  const view = manual ?? options.automatic
  const globe = useMemo(() => globeProjection(view, size), [view, size])
  const motionAllowed = !options.reducedMotion && !options.paused

  useLayoutEffect(() => {
    const element = ref.current
    if (!element) return
    const measure = () => {
      const { width, height } = element.getBoundingClientRect()
      if (width && height) {
        setSize((previous) =>
          previous.width === width && previous.height === height
            ? previous
            : { width, height }
        )
      }
    }
    measure()
    const observer =
      typeof ResizeObserver === 'undefined' ? null : new ResizeObserver(measure)
    observer?.observe(element)
    return () => observer?.disconnect()
  }, [])

  function stopMotion() {
    cancelAnimationFrame(animation.current)
    setSpinning(false)
  }
  function reset() {
    stopMotion()
    setManual(undefined)
    options.clearSelection()
  }
  function zoom(factor: number) {
    stopMotion()
    setManual(zoomGlobe(view, size, factor))
  }
  const wheel = useEffectEvent((event: WheelEvent) => {
    const box = ref.current?.getBoundingClientRect()
    if (!box?.width || !box.height || !event.deltaY || points.current.size) {
      return
    }
    let unit = 1
    if (event.deltaMode === 1) unit = 16
    if (event.deltaMode === 2) unit = box.height
    const factor = Math.exp(
      -Math.max(-200, Math.min(200, event.deltaY * unit)) * 0.0025
    )
    const next = zoomGlobe(view, box, factor, {
      x: event.clientX - box.left,
      y: event.clientY - box.top,
    })
    if (next === view) return
    event.preventDefault()
    stopMotion()
    setManual(next)
  })
  useEffect(() => {
    const element = ref.current
    if (!element) return
    element.addEventListener('wheel', wheel, { passive: false })
    return () => element.removeEventListener('wheel', wheel)
  }, [])

  // Repeated SSE counts for the same city must not move the camera back after a drag.
  const focus = useEffectEvent(() => {
    if (!options.selected && spinning && !options.reducedMotion) {
      setManual(undefined)
      return
    }
    stopMotion()
    const target = options.focus
    if (!target || options.reducedMotion) {
      setManual(target)
      return
    }
    const from = view
    const delta = wrapLongitude(target.longitude - from.longitude)
    const start = performance.now()
    const move = (now: number) => {
      const t = Math.min(1, Math.max(0, (now - start) / 650))
      const f = t * t * (3 - 2 * t)
      const mix = (a: number, b: number) => a + (b - a) * f
      setManual({
        longitude: wrapLongitude(from.longitude + delta * f),
        latitude: mix(from.latitude, target.latitude),
        zoom: Math.exp(mix(Math.log(from.zoom), Math.log(target.zoom))),
        horizon: mix(from.horizon, target.horizon),
      })
      if (t < 1) animation.current = requestAnimationFrame(move)
    }
    animation.current = requestAnimationFrame(move)
  })
  useLayoutEffect(() => {
    focus()
    return () => cancelAnimationFrame(animation.current)
  }, [options.selected, options.layer, options.reducedMotion])

  useEffect(() => {
    if (!spinning || !motionAllowed) return
    let previous = performance.now()
    let frame = 0
    const rotate = (now: number) => {
      const dt = Math.min(100, now - previous)
      if (dt >= 40) {
        setManual((current) =>
          turnGlobe(current ?? options.automatic, dt * 0.005, 0)
        )
        previous = now
      }
      frame = requestAnimationFrame(rotate)
    }
    const observer =
      typeof IntersectionObserver === 'undefined'
        ? null
        : new IntersectionObserver((entries) => {
            cancelAnimationFrame(frame)
            if (entries.some((entry) => entry.isIntersecting)) {
              previous = performance.now()
              frame = requestAnimationFrame(rotate)
            }
          })
    if (observer && ref.current) observer.observe(ref.current)
    else frame = requestAnimationFrame(rotate)
    return () => {
      observer?.disconnect()
      cancelAnimationFrame(frame)
    }
  }, [spinning, motionAllowed, options.automatic])

  function begin() {
    const [start, second] = points.current.values()
    gesture.current = start
      ? {
          start,
          view,
          radius: globe.radius,
          distance: second
            ? Math.max(1, Math.hypot(second.x - start.x, second.y - start.y))
            : 0,
        }
      : null
  }
  function down(e: PointerEvent<SVGSVGElement>) {
    if (e.button !== 0 || points.current.size === 2) return
    if (e.target instanceof Element && e.target.closest('[role="button"]')) {
      return
    }
    stopMotion()
    points.current.set(e.pointerId, { x: e.clientX, y: e.clientY })
    e.currentTarget.setPointerCapture?.(e.pointerId)
    begin()
  }
  function move(e: PointerEvent<SVGSVGElement>) {
    const start = gesture.current
    if (!start || !points.current.has(e.pointerId)) return
    points.current.set(e.pointerId, { x: e.clientX, y: e.clientY })
    const [a, b] = points.current.values()
    if (b && start.distance) {
      setManual(
        zoomGlobe(
          start.view,
          size,
          Math.hypot(b.x - a.x, b.y - a.y) / start.distance
        )
      )
      return
    }
    const dx = a.x - start.start.x
    const dy = a.y - start.start.y
    if (Math.hypot(dx, dy) < 3 && !dragging) return
    setDragging(true)
    setManual(
      turnGlobe(start.view, (-70 * dx) / start.radius, (65 * dy) / start.radius)
    )
  }
  function up(e: PointerEvent<SVGSVGElement>) {
    if (!points.current.delete(e.pointerId)) return
    begin()
    if (!points.current.size) setDragging(false)
    if (e.currentTarget.hasPointerCapture?.(e.pointerId)) {
      e.currentTarget.releasePointerCapture(e.pointerId)
    }
  }
  function keyDown(event: KeyboardEvent<SVGSVGElement>) {
    if (event.altKey || event.ctrlKey || event.metaKey) return
    const directions: Record<string, [number, number]> = {
      ArrowLeft: [-12, 0],
      ArrowRight: [12, 0],
      ArrowUp: [0, 10],
      ArrowDown: [0, -10],
    }
    const direction = directions[event.key]
    if (direction) {
      stopMotion()
      setManual(
        turnGlobe(view, direction[0] / view.zoom, direction[1] / view.zoom)
      )
    } else if (['Home', '0', 'Escape'].includes(event.key)) reset()
    else if (['+', '='].includes(event.key)) zoom(1.28)
    else if (event.key === '-') zoom(1 / 1.28)
    else return
    event.preventDefault()
  }
  return {
    globe,
    dragging,
    reset,
    zoom,
    manual: !!manual,
    spinning: spinning && motionAllowed,
    toggleSpin: () => {
      cancelAnimationFrame(animation.current)
      if (options.selected) options.clearSelection()
      setSpinning(!spinning)
    },
    events: {
      ref,
      onPointerDown: down,
      onPointerMove: move,
      onPointerUp: up,
      onPointerCancel: up,
      onLostPointerCapture: up,
      onKeyDown: keyDown,
    },
  }
}
