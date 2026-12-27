from typing import Any

from ..db import Connection


async def list_windows(conn: Connection, panel: str) -> list[dict[str, Any]]:
    cursor = await conn.execute(
        """
        SELECT hotel_id, window_start, window_end, check_ins, batch_id, written_at
        FROM panel_window WHERE panel = %s ORDER BY hotel_id, window_start
        """,
        (panel,),
    )
    return await cursor.fetchall()
