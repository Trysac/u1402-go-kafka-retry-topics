// Package gokafkaretrytopics is a small, dependency-free Go library: Kafka consumer with tiered retry topics of growing delay, a dead-letter topic, per-key ordering and Prometheus metrics
//
// The public API is every exported identifier of this root package. Functions are pure: they do
// no I/O, keep no global mutable state and report invalid input through returned errors.
package gokafkaretrytopics
