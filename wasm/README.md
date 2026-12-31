# SpeedyDB `wasm32` + OPFS Browser Core

Zero-dependency Rust columnar table (`SPDBWSM1`), sparse zone-map pruning, and Origin Private File System (OPFS) persistence bridge for running SpeedyDB fully client-side alongside WebGPU.

## Build
```bash
rustup target add wasm32-unknown-unknown
cargo build --manifest-path wasm/Cargo.toml --target wasm32-unknown-unknown --release
```

## Run unit tests natively
```bash
cargo test --manifest-path wasm/Cargo.toml
```
