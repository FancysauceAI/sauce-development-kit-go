# Contributing

For a change to the public API, open an issue describing the use case. Include a focused test and an example for new behavior. Use synthetic data and local endpoints. Keep vendor client dependencies in the integration module.

Run these checks from the repository root.

```sh
gofmt -l .
go vet ./...
go test -race ./...
(cd integration && go test .)
```

The last command needs Go 1.26 or later for the pinned provider libraries. Tests run without provider accounts or a FancySauce API key. For wire changes, compare the resource, span attributes, identity and content handling with the [TypeScript SDK](https://github.com/FancysauceAI/sauce-development-kit).
