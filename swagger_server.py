import argparse
import json
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent
API_PATHS = {"/query", "/log"}
SWAGGER_HTML = """<!doctype html>
<html lang="ru">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Raft client API</title>
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css">
</head>
<body>
    <div id="swagger-ui"></div>
    <script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
    <script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-standalone-preset.js"></script>
    <script>
        window.onload = () => {
            window.ui = SwaggerUIBundle({
                url: "/client_openapi.json",
                dom_id: "#swagger-ui",
                deepLinking: true,
                presets: [
                    SwaggerUIBundle.presets.apis,
                    SwaggerUIStandalonePreset
                ],
                layout: "StandaloneLayout"
            });
        };
    </script>
</body>
</html>
"""


class SwaggerServer(ThreadingHTTPServer):
    daemon_threads = True
    api_url: str
    spec: dict


class SwaggerHandler(BaseHTTPRequestHandler):
    server: SwaggerServer

    def do_GET(self) -> None:
        path = urllib.parse.urlsplit(self.path).path
        if path in {"/", "/docs"}:
            self.send_body(200, SWAGGER_HTML.encode("utf-8"), "text/html; charset=utf-8")
        elif path == "/client_openapi.json":
            self.send_json(200, self.server.spec)
        elif path in API_PATHS:
            self.proxy()
        else:
            self.send_json(404, {"detail": "Not found"})

    def do_POST(self) -> None:
        if urllib.parse.urlsplit(self.path).path == "/query":
            self.proxy()
        else:
            self.send_json(404, {"detail": "Not found"})

    def proxy(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length else None
        headers = {
            name: self.headers[name]
            for name in ("Content-Type", "Accept")
            if name in self.headers
        }
        request = urllib.request.Request(
            self.server.api_url + self.path,
            data=body,
            headers=headers,
            method=self.command,
        )
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                self.send_body(
                    response.status,
                    response.read(),
                    response.headers.get("Content-Type", "application/json"),
                )
        except urllib.error.HTTPError as error:
            self.send_body(
                error.code,
                error.read(),
                error.headers.get("Content-Type", "application/json"),
            )
        except (urllib.error.URLError, TimeoutError) as error:
            self.send_json(502, {"detail": f"Raft node unavailable: {error}"})

    def send_json(self, status: int, data) -> None:
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_body(status, body, "application/json; charset=utf-8")

    def send_body(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


def main() -> None:
    parser = argparse.ArgumentParser(description="Swagger UI для Raft client API")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--api-url", default="http://127.0.0.1:8001")
    args = parser.parse_args()

    spec = json.loads((ROOT / "client_openapi.json").read_text(encoding="utf-8"))
    spec["servers"] = [{"url": "/"}]

    server = SwaggerServer((args.host, args.port), SwaggerHandler)
    server.api_url = args.api_url.rstrip("/")
    server.spec = spec
    print(f"Swagger UI: http://{args.host}:{args.port}/docs")
    print(f"API proxy: {server.api_url}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
