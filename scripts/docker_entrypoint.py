"""Container startup script: runs ETL bootstrap if needed, then serves FastMCP over HTTP."""

from __future__ import annotations

import logging
import os

from cityops_mcp.config import Settings
from cityops_mcp.etl import run_etl
from cityops_mcp.server import create_server

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def main() -> None:
    settings = Settings.from_env()
    cutoff = os.getenv("CITYOPS_CUTOFF_DATE", "").strip() or None

    if not settings.analytics_db_path.exists():
        logger.info("Analytics database missing; running initial ETL (cutoff=%s)...", cutoff)
        reports = run_etl(settings=settings, cutoff_date=cutoff)
        for rep in reports:
            logger.info(
                "Ingested %s: loaded=%d duplicates_removed=%d quarantined=%d max_date=%s",
                rep.dataset_name,
                rep.rows_loaded,
                rep.duplicates_removed,
                rep.rows_quarantined,
                rep.max_date,
            )

    server = create_server(settings=settings)
    logger.info("Starting cityops-mcp HTTP server on %s:%d/mcp", settings.mcp_host, settings.mcp_port)
    server.run(
        transport="http",
        host=settings.mcp_host,
        port=settings.mcp_port,
        path="/mcp",
        show_banner=False,
    )


if __name__ == "__main__":
    main()
