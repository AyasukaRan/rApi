#!/usr/bin/env python3
"""Private synthetic upstream; never configure this fixture as a public service."""
import argparse
import base64
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import secrets
import struct
import threading
import time

MODEL = 'gpt-4o-mini'
CHAT_USAGE = {'prompt_tokens': 1000, 'completion_tokens': 100, 'total_tokens': 1100,
              'prompt_tokens_details': {'cached_tokens': 0}}
RESPONSE_USAGE = {'input_tokens': 1000, 'output_tokens': 100, 'total_tokens': 1100,
                  'input_tokens_details': {'cached_tokens': 0}}


def read_exact(reader, length):
    data = bytearray()
    while len(data) < length:
        part = reader.read(length - len(data))
        if not part:
            raise EOFError('WebSocket ended before its terminal event')
        data.extend(part)
    return bytes(data)


def read_frame(reader):
    first, second = read_exact(reader, 2)
    if first & 0x70 or not first & 0x80:
        raise ValueError('fixture only supports complete uncompressed frames')
    size = second & 127
    if size == 126:
        size = struct.unpack('!H', read_exact(reader, 2))[0]
    elif size == 127:
        size = struct.unpack('!Q', read_exact(reader, 8))[0]
    if size > 2**20:
        raise ValueError('fixture frame is too large')
    mask = read_exact(reader, 4) if second & 128 else b''
    payload = read_exact(reader, size)
    if mask:
        payload = bytes(value ^ mask[index % 4] for index, value in enumerate(payload))
    return first & 15, payload


def send_frame(writer, payload, opcode=1, masked=False):
    if isinstance(payload, str):
        payload = payload.encode()
    size = len(payload)
    prefix = bytes([0x80 | opcode])
    flag = 128 if masked else 0
    if size < 126:
        prefix += bytes([flag | size])
    elif size < 65536:
        prefix += bytes([flag | 126]) + struct.pack('!H', size)
    else:
        prefix += bytes([flag | 127]) + struct.pack('!Q', size)
    if masked:
        mask = secrets.token_bytes(4)
        prefix += mask
        payload = bytes(value ^ mask[index % 4] for index, value in enumerate(payload))
    writer.write(prefix + payload)
    writer.flush()


class FixtureServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, config):
        super().__init__(address, Handler)
        self.config = config
        self.lock = threading.Lock()
        self.gates = {}

    def handle_error(self, request, client_address):
        # Neither raw requests nor authorization headers belong in fixture logs.
        pass


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *_):
        pass

    def authorized(self, name):
        return hmac.compare_digest(self.headers.get('Authorization', ''),
                                   'Bearer ' + self.server.config[name])

    def respond(self, body, status=200):
        data = json.dumps(body, separators=(',', ':')).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def control(self):
        if not self.authorized('control_token'):
            self.respond({'error': 'unauthorized'}, 401)
            return
        action, _, gate = self.path.removeprefix('/control/').partition('/')
        with self.server.lock:
            if action == 'status':
                self.respond({key: {field: value[field] for field in ('started', 'completed', 'failed', 'calls')}
                              for key, value in self.server.gates.items()})
                return
            if not re.fullmatch(r'[a-z0-9_-]{1,96}', gate):
                self.respond({'error': 'invalid gate'}, 400)
                return
            if action == 'hold' and gate not in self.server.gates:
                self.server.gates[gate] = {'release': threading.Event(), 'started': False,
                                           'completed': False, 'failed': False, 'calls': 0}
            elif action == 'release' and gate in self.server.gates:
                self.server.gates[gate]['release'].set()
            else:
                self.respond({'error': 'gate state conflict'}, 409)
                return
        self.respond({'ok': True})

    def do_GET(self):
        if self.path.startswith('/control/'):
            self.control()
            return
        if self.path != '/v1/responses' or self.headers.get('Upgrade', '').lower() != 'websocket':
            self.respond({'error': 'unknown fixture path'}, 404)
            return
        if not self.authorized('upstream_token'):
            self.respond({'error': 'unauthorized'}, 401)
            return
        key = self.headers.get('Sec-WebSocket-Key', '')
        accept = base64.b64encode(hashlib.sha1((key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').encode()).digest()).decode()
        self.send_response(101)
        self.send_header('Upgrade', 'websocket')
        self.send_header('Connection', 'Upgrade')
        self.send_header('Sec-WebSocket-Accept', accept)
        self.end_headers()
        self.wfile.flush()
        while True:
            opcode, payload = read_frame(self.rfile)
            if opcode == 8:
                send_frame(self.wfile, payload, 8)
                return
            if opcode == 9:
                send_frame(self.wfile, payload, 10)
                continue
            if opcode != 1:
                continue
            body = json.loads(payload)
            self.generation(body, 'ws')

    def do_POST(self):
        if self.path.startswith('/control/'):
            self.control()
            return
        if self.path != '/v1/chat/completions' or not self.authorized('upstream_token'):
            self.respond({'error': 'unknown or unauthorized fixture path'}, 400)
            return
        size = int(self.headers.get('Content-Length', '0'))
        if size <= 0 or size > 2**20:
            self.respond({'error': 'invalid fixture body'}, 400)
            return
        body = json.loads(read_exact(self.rfile, size))
        self.generation(body, 'sse' if body.get('stream') else 'json')

    def generation(self, body, mode):
        matches = re.findall(r'split-fixture:([a-z0-9_-]{1,96})', json.dumps(body))
        if len(matches) != 1 or body.get('model') != MODEL:
            raise ValueError('unrecognized synthetic request')
        gate = matches[0]
        with self.server.lock:
            entry = self.server.gates[gate]
            entry['calls'] += 1
            entry['started'] = True
        response_id = 'fixture-' + gate
        try:
            if mode == 'sse':
                self.send_response(200)
                self.send_header('Content-Type', 'text/event-stream')
                self.send_header('Cache-Control', 'no-cache')
                self.send_header('Connection', 'close')
                self.send_header('X-Request-ID', response_id)
                self.end_headers()
                self.sse({'id': response_id, 'object': 'chat.completion.chunk', 'model': MODEL,
                          'choices': [{'index': 0, 'delta': {'role': 'assistant', 'content': 'fixture '}, 'finish_reason': None}]})
                # The existing relay holds one data frame to inspect final usage.
                self.sse({'id': response_id, 'object': 'chat.completion.chunk', 'model': MODEL,
                          'choices': [{'index': 0, 'delta': {}, 'finish_reason': None}]})
            elif mode == 'ws':
                send_frame(self.wfile, json.dumps({'type': 'response.created', 'response': {'id': response_id, 'status': 'in_progress'}}))
                send_frame(self.wfile, json.dumps({'type': 'response.output_text.delta', 'response_id': response_id, 'delta': 'fixture '}))
            deadline = time.monotonic() + 1800
            while not entry['release'].wait(1):
                if time.monotonic() >= deadline:
                    raise TimeoutError('fixture release deadline expired')
                if mode == 'sse':
                    self.wfile.write(b': fixture-held\n\n')
                    self.wfile.flush()
            if mode == 'json':
                self.respond({'id': response_id, 'object': 'chat.completion', 'created': int(time.time()), 'model': MODEL,
                              'choices': [{'index': 0, 'message': {'role': 'assistant', 'content': 'fixture complete'}, 'finish_reason': 'stop'}],
                              'usage': CHAT_USAGE})
            elif mode == 'sse':
                self.sse({'id': response_id, 'object': 'chat.completion.chunk', 'model': MODEL,
                          'choices': [{'index': 0, 'delta': {'content': 'complete'}, 'finish_reason': 'stop'}]})
                self.sse({'id': response_id, 'object': 'chat.completion.chunk', 'model': MODEL, 'choices': [], 'usage': CHAT_USAGE})
                self.wfile.write(b'data: [DONE]\n\n')
                self.wfile.flush()
                self.close_connection = True
            else:
                send_frame(self.wfile, json.dumps({'type': 'response.output_text.delta', 'response_id': response_id, 'delta': 'complete'}))
                send_frame(self.wfile, json.dumps({'type': 'response.completed', 'response': {'id': response_id, 'status': 'completed', 'model': MODEL,
                                                 'output': [{'type': 'message', 'id': response_id + '-message', 'status': 'completed', 'role': 'assistant',
                                                             'content': [{'type': 'output_text', 'text': 'fixture complete', 'annotations': []}]}],
                                                 'usage': RESPONSE_USAGE}}))
            with self.server.lock:
                entry['completed'] = True
        except Exception:
            with self.server.lock:
                entry['failed'] = True
            raise

    def sse(self, body):
        body['created'] = int(time.time())
        self.wfile.write(('data: ' + json.dumps(body, separators=(',', ':')) + '\n\n').encode())
        self.wfile.flush()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text())
    FixtureServer(('0.0.0.0', 8081), config).serve_forever()
