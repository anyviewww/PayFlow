"""Local webhook receiver for compose.demo.yaml only."""

from aiohttp import web


async def receive(request):
    print(request.headers.get("Idempotency-Key"), await request.json(), flush=True)
    return web.Response(status=503 if request.path == "/fail" else 204)


if __name__ == "__main__":
    app = web.Application()
    app.router.add_post("/hook", receive)
    app.router.add_post("/fail", receive)
    web.run_app(app, port=8080)
