import pytest
from httpx import ASGITransport, AsyncClient

from app.main import create_app


@pytest.mark.integration
@pytest.mark.asyncio
async def test_readiness_connects_to_real_dependencies() -> None:
    app = create_app()
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/ready")
    assert response.status_code == 200, response.text
    assert response.json() == {"ready": True, "postgres": True, "redis": True}
