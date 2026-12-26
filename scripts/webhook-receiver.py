import http.server, sys, json
LOG = sys.argv[2]
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        with open(LOG, 'a') as f:
            f.write(json.dumps({'path': self.path, 'body': body.decode('utf-8', 'replace'), 'sig': self.headers.get('X-NexusMQ-Signature'),
                                'entity': self.headers.get('X-NexusMQ-Entity')}) + '\n')
        code = 422 if b'reject-me' in body else 200
        self.send_response(code); self.end_headers(); self.wfile.write(b'nope' if code != 200 else b'ok')
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(('127.0.0.1', int(sys.argv[1])), H).serve_forever()
