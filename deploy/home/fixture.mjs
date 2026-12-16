import http from 'node:http'
const streams = new Set()
const version = process.env.VERSION
const componentControl = process.env.COMPONENT_CONTROL === '1'
let state = 'ready'
if (componentControl) {
  process.on('SIGUSR1', () => { state = 'ready' })
  process.on('SIGUSR2', () => { state = 'draining' })
}
if (process.env.UNEXPECTED_CONTROL_FAIL === '1') {
  process.on('SIGUSR1', () => process.exit(91))
  process.on('SIGUSR2', () => process.exit(92))
}
http.createServer((req, res) => {
  res.setHeader('X-New-Api-Version', version)
  const path = req.url.split('?')[0]
  if (path === '/internal/health' && process.env.HEALTH_REDIRECT) {
    res.writeHead(302, {Location: process.env.HEALTH_REDIRECT})
    res.end()
    return
  }
  if (path === '/internal/health' && componentControl) {
    res.setHeader('X-New-Api-Component-Control', '1')
  }
  if (path === '/component-status') {
    res.writeHead(200, {'Content-Type':'application/json'})
    res.end(JSON.stringify({state}))
    return
  }
  if (path === '/stream') {
    res.writeHead(200, {'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache'})
    res.write(`data: ${version}:start\n\n`)
    streams.add(res)
    res.on('close', () => streams.delete(res))
    return
  }
  if (path === '/release') {
    for (const stream of streams) stream.end(`data: ${version}:end\n\n`)
    res.end('released')
    return
  }
  if (path === '/fail' || process.env.UNHEALTHY === '1') {
    res.writeHead(503, {'Content-Type':'application/json'})
    res.end('{"success":false}')
    return
  }
  if (path === '/v1/models') {
    res.writeHead(401, {'Content-Type':'application/json'})
    res.end('{"error":"fixture credential required"}')
    return
  }
  res.writeHead(200, {'Content-Type':'application/json'})
  res.end(JSON.stringify({success:true, data:{version, instance:process.env.INSTANCE}}))
}).listen(3000, '0.0.0.0')
