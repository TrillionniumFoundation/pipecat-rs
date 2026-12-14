# Pipecat: HIA native rewrite

Pipecat is a real-time voice and multimodal pipeline project. This repository is
migrating its existing Rust implementation to executable HIA Core v8 modules.

The HIA implementation is under [`hia/`](hia/README.md). Its compiler emits
Linux x86-64 machine code directly, with no generated C, Rust or LLVM code.
Python currently drives compilation and independent tests; this is not a
self-hosted build or a completed whole-application rewrite.

The existing implementation and its acceptance limits are documented in
[`rust/README.md`](rust/README.md). It remains the behavior reference and runnable
application until the HIA replacement has passed the corresponding integration
gates. A native codec or state kernel does not establish provider, transport,
model inference, browser, or physical audio-device parity.

## Build and test HIA

Use the compiler revision and source-byte manifest in
[`hia/toolchain.lock.json`](hia/toolchain.lock.json). See the HIA README for
checkout and build commands. No provider credentials are needed for the native
codec tests.

## License

BSD-2-Clause. See [LICENSE](LICENSE). Third-party model assets and vendored native
backends retain their own documented provenance and licenses.
