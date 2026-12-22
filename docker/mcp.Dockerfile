# The MCP server's own container (Slice 10). It holds only the agent's key, mounted at runtime.
#
# Only what the server needs is installed: no Kafka client, no dbt, no Airflow and no Anthropic SDK, so this
# container can do nothing except serve the six read-only tools (and search_knowledge, if switched on).
# Same pins as pyproject.toml.
FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/opt/recon/src HOME=/tmp
RUN pip install --no-cache-dir \
        "mcp==2.3.0" "snowflake-connector-python~=4.8" "duckdb>=1.4,<1.5" "pydantic~=2.14" "python-dotenv~=1.2" \
        "pyyaml>=6" "databricks-sql-connector>=4.1,<4.5" "databricks-sdk>=0.68,<0.118"

COPY src /opt/recon/src
# Client configs (names, catalogs, ports: no secrets). A Databricks client's server reads its own from here.
COPY tenants /opt/recon/tenants

# search_knowledge (Slice 13), served only when COPILOT_KNOWLEDGE=true. The corpus is the runbook, the discovery
# notes and the synthetic past case notes (no warehouse data, no answers). The local embedding model and the
# index are built into the image, so the running server needs no network for them.
RUN pip install --no-cache-dir "fastembed~=0.10.0"
COPY docs/RUNBOOK.md docs/DISCOVERY.md /opt/recon/docs/
COPY knowledge /opt/recon/knowledge
ENV KNOWLEDGE_MODEL_CACHE=/opt/recon/models KNOWLEDGE_DB_PATH=/opt/recon/knowledge.duckdb
RUN cd /opt/recon && python -m recon.knowledge build

# Not root. The access log goes to a named volume owned by this user.
RUN useradd --uid 10001 --no-create-home recon && mkdir -p /var/log/recon_mcp && chown recon /var/log/recon_mcp
USER recon

EXPOSE 8765
HEALTHCHECK --interval=10s --timeout=3s --retries=6 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8765/healthz', timeout=2)"
CMD ["python", "-m", "recon.mcp_server", "--http", "--host", "0.0.0.0", "--port", "8765"]
