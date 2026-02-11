# Claude AI Guidelines

This file provides compatibility with Claude-based editors and tools.

**For full project documentation, see [AGENT.md](AGENT.md).**

---

All agent guidelines, architecture details, code conventions, and development workflows are documented in `AGENT.md`. This file exists to ensure compatibility across different AI-powered development environments (Windsurf Cascade, Cursor, Claude, etc.).

## Quick Reference

```bash
# Build and verify
go build ./...
go fmt ./...
go vet ./...
go test ./...

# Run benchmarks
go test -bench=. -benchmem ./...
```

## Key Files

| File | Purpose |
|------|---------|
| `AGENT.md` | Complete AI agent guidelines |
| `README.md` | User documentation |
| `docs/ARCHITECTURE.md` | Detailed architecture |
| `db.go` | Main database API |
| `internal/` | Internal packages |

See [AGENT.md](AGENT.md) for complete details.
