# Spanner MCP

Start `spanner-mcp` to serve the read-only `plan` and `get_ddl` tools over stdio.

To expose `update_ddl`, start the server with
`--update-ddl-database projects/PROJECT/instances/INSTANCE/databases/DATABASE`.
The tool accepts writes only to that database and uses the server's Google Cloud
credentials. The read tools continue to use the database supplied in each request.
