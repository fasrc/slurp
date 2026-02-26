#!/bin/bash
set -e

PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "Installing MCP servers for slurp (project scope)..."

# Smaak — taste packages (goose-group.slurp)
if [ -z "$SMAAK_API_KEY" ]; then
  echo "Warning: SMAAK_API_KEY not set. Set it in your environment or .env file."
fi
claude mcp add smaak-mcp \
  --scope project \
  -e SMAAK_API_KEY="$SMAAK_API_KEY" \
  -e SMAAK_API_BASE="https://api.smaak.ai/v1" \
  -- npx -y smaak-mcp@latest

# Context7 — library documentation lookup
claude mcp add context7 \
  --scope project \
  --transport http \
  https://mcp.context7.com/mcp

# Serena — language-aware code intelligence (Python, C, Lua, Bash)
claude mcp add serena \
  --scope project \
  -- uv run serena start-mcp-server --context ide-assistant --project "$PROJECT_DIR"

# Sequential thinking — structured reasoning
claude mcp add sequential-thinking \
  --scope project \
  -- npx -y @modelcontextprotocol/server-sequential-thinking

# Memory keeper — persistent context across sessions
claude mcp add memory-keeper \
  --scope project \
  -- npx -y mcp-memory-keeper

echo "Done. Run 'claude mcp list' to verify."
