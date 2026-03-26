# MCP Integration

The Neo4j species interaction graph can be queried by AI agents via the [Neo4j MCP Server](https://github.com/neo4j-contrib/mcp-neo4j).

## Setup

Add to your MCP client configuration (e.g., Claude Desktop, Cursor, or similar):

```json
{
  "mcpServers": {
    "neo4j": {
      "command": "uvx",
      "args": ["mcp-neo4j"],
      "env": {
        "NEO4J_URI": "bolt://localhost:7687",
        "NEO4J_USER": "neo4j",
        "NEO4J_PASSWORD": "your_password_here"
      }
    }
  }
}
```

## What This Enables

With the MCP server running, an AI agent can:

- Query species interaction networks in natural language
- Explore predator-prey, pollination, and parasitism relationships
- Traverse taxonomic hierarchies
- Combine graph traversals with reasoning

## Example Prompts

- "What species does the honeybee interact with?"
- "Show me the food web around Atlantic cod"
- "Which plant families have the most pollinator interactions?"
- "Find parasitic relationships involving birds in Sweden"