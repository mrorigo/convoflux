1. Extract and manually test a reusable capture manager from the CLI.
2. Add stdio MCP mode with start, status, cursor-based transcript retrieval, and stop.
3. Test with at least two MCP hosts, including start/stop, client disconnect, shutdown draining, permission prompts, and no stdout contamination.
4. Add transcript resource subscriptions where clients support them; preserve polling for compatibility.
