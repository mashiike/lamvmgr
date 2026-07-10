# Contributing

Thanks for your interest in contributing to lamvmgr!

## Development setup

```bash
go generate ./...   # mockgen
go build ./...
go test ./...
```

`go generate` regenerates the `*_mock_test.go` files from the interfaces marked with a `//go:generate go run go.uber.org/mock/mockgen ...` directive (see `store.go`, `lambdamicrovms_client.go`, `scheduler_client.go`, `consumer.go`). Re-run it whenever one of those interfaces changes.

**Do not hand-edit the generated `*_mock_test.go` files.** They will be overwritten.

## Code style

- Run `golangci-lint run ./...` before submitting; it must report 0 issues.
- Do not add `//nolint` suppressions. Fix the underlying issue instead.
- Exported identifiers need GoDoc comments; avoid inline comments.
- See `CLAUDE.md` for the full set of project conventions.

## Submitting changes

- One logical change per pull request.
- Update `README.md` and `README.ja.md` together when documentation changes are needed.

## Reporting security issues

See [SECURITY.md](SECURITY.md). Do not open a public issue for security vulnerabilities.
