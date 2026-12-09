import httpx

from app.config import Settings, valid_demo_url


def allowed_destination(config: Settings, url: str) -> bool:
    return (
        config.delivery_demo_mode
        and config.environment in {"development", "test"}
        and url in config.delivery_demo_urls
        and valid_demo_url(url)
    )


class DemoTransport(httpx.AsyncBaseTransport):
    """Apply an exact, literal-loopback policy before HTTPX can use a socket."""

    def __init__(self, config: Settings, limits: httpx.Limits) -> None:
        self.config = config
        self.transport = httpx.AsyncHTTPTransport(
            verify=True,
            trust_env=False,
            retries=0,
            limits=limits,
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if not allowed_destination(self.config, str(request.url)):
            raise httpx.UnsupportedProtocol("Destination outside the configured demo policy")
        return await self.transport.handle_async_request(request)

    async def aclose(self) -> None:
        await self.transport.aclose()
