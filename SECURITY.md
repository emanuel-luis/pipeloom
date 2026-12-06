# Security policy

## Supported versions

pipeloom 0.0.2 is a placeholder with no functionality. Once 0.1 ships, only the latest minor
release gets security fixes.

## Threat note: the MCP server

`pipeloom-mcp` (ADR-0062) gives an AI agent read access to run artifacts. Names, file paths, SQL text,
diagnostic messages and result rows in those files are written by project authors and by models, so
an agent must treat them as untrusted input (prompt injection through artifact text).

- Every tool answer is wrapped in a `<pipeloom-data untrusted="true">` envelope, and a less-than
  sign inside the data is escaped so text cannot close the envelope. The server instructions tell the
  client to treat the content as data.
- The server is read-only: no tool writes, runs SQL, starts a run or reads table data, and it imports
  no engine or project code. A test lists the tools and asserts each one declares itself read-only and
  leaves the artifacts folder byte-identical.
- It reads one artifacts root named at start, and a run id is checked against a strict pattern, so a
  request cannot leave that folder. Run it on artifacts you are willing to show the agent: artifacts
  can hold paths and SQL text.
- The envelope lowers the risk; it does not remove it. An agent that can also write files or call
  other tools can still be steered by text it reads. Give it no more tools than it needs.

## Reporting a vulnerability

Do not open a public issue.

- Use GitHub private vulnerability reporting (the Security tab, "Report a vulnerability").
- If that is unavailable, email emanuel.filho08@gmail.com.

Expect an acknowledgement within a few days. Fixes are disclosed in the changelog.
