import asyncio
import logging
import os

import aiohttp

LOGGER = logging.getLogger("Tower")

# The floors, and the towns between them
TOWER_QUERY = "(rf_player_tower_step > 0) or (rf_player_tower_town_floor > 0)"


async def get_tower_char_ids() -> set[str]:
    """Ids of the characters in the tower, from the towns' metrics in Prometheus.

    RavenNest has a flag for this, but games on the v2 connection never set it
    (as of v0.9.8.5a). Empty if PROMETHEUS_URL isn't set or can't be read, which
    leaves only RavenNest's flag.
    """
    url = os.getenv("PROMETHEUS_URL", "").rstrip("/")
    if not url:
        return set()
    try:
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=3)
        ) as session:
            async with session.get(
                f"{url}/api/v1/query", params={"query": TOWER_QUERY}
            ) as response:
                response.raise_for_status()
                data = await response.json()
        return {
            series["metric"]["player_id"].lower() for series in data["data"]["result"]
        }
    except (
        aiohttp.ClientError,
        asyncio.TimeoutError,
        ValueError,
        KeyError,
        TypeError,
    ) as e:
        LOGGER.warning(f"Couldn't read who is in the tower: {type(e).__name__} {e}")
        return set()
