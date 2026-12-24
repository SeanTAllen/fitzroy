# Fitzroy

Fitzroy is a stream processing project in Pony.

## Status

The first milestone provides a test harness for running worker processes. The stream processing API is still in development.

## Build and test

Use Linux with kernel 5.3 or later, GNU Make, [ponyc 0.78.2](https://github.com/ponylang/ponyc/releases/tag/0.78.2) and [Corral 0.9.2](https://github.com/ponylang/corral/releases/tag/0.9.2). Run these commands from the project root.

```sh
corral fetch
make lint
make test
make test config=debug
```

`make build` compiles the test runner and its child process into `build/release/`. Set `config=debug` to use `build/debug/` instead. `make integration` runs only the process tests.

After the child signals readiness on stdout, the harness sends input on stdin. A successful run requires exact matches on stdout and stderr and exit status zero.
