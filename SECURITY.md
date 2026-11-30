# Security Policy

## Reporting Vulnerabilities

If you discover a security vulnerability, please report it responsibly:

1. **Do not** open a public GitHub issue
2. Use [GitHub Security Advisories](https://github.com/Shtanglitza/rama-sail-graph/security/advisories/new) to report privately
3. Include steps to reproduce, impact assessment, and any suggested fixes

We will acknowledge receipt within 48 hours and provide a timeline for resolution.

## Scope

The following are in scope for security reports:

- SPARQL injection or query manipulation
- Resource exhaustion / denial of service via crafted queries
- Authentication bypass (when auth is configured)
- Information disclosure via error messages or metrics
- Unsafe deserialization or code execution

## Known Limitations

The SPARQL HTTP endpoint (`rama-sail.server.sparql`) is designed for **internal/trusted network** use:

- It listens on `127.0.0.1` unless `--bind` names another address
- It is read-only unless started with `--allow-updates`; writes can then require a single shared Bearer token (`--auth-token`). There are no users or per-graph permissions
- CORS allows all origins by default (`--cors-origin` restricts it)
- `/sparql` and JSON-LD request bodies are capped (`--max-body`, 10 MB) and requests run at most 32 at once (`--max-concurrent`), but there is no per-client rate limiting and no TLS
- A JSON-LD upload may name a remote `@context`. The server fetches it only if it is on RDF4J's list of well-known contexts (schema.org, W3C vocabularies and similar), so a write can cause an outbound HTTPS request to those hosts. Other URLs and `file:` paths are refused

These are documented design choices for the current version. If you deploy this endpoint on untrusted networks, put it behind a reverse proxy with TLS, authentication and rate limiting.

## Supported Versions

| Version | Supported |
|---------|-----------|
| 0.1.x   | Yes       |
