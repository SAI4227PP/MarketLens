SHELL := /bin/sh

.PHONY: fmt lint test run-api run-rust

fmt:
	go fmt ./...
	cargo fmt --all

lint:
	go vet ./...
	cargo clippy --all-targets --all-features -- -D warnings

test:
	go test ./...
	cargo test

run-api:
	go run ./api

run-rust:
	cargo run
