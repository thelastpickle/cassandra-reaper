Reaper for Apache Cassandra
============================

[![Go](https://github.com/thelastpickle/cassandra-reaper/actions/workflows/go.yml/badge.svg?branch=go)](https://github.com/thelastpickle/cassandra-reaper/actions/workflows/go.yml?query=branch%3Ago)

Reaper is a centralized, stateful tool for running Apache Cassandra repairs against single or
multi-site clusters. It runs repairs in segments, several at a time on different nodes, and
schedules them.

This branch holds Reaper written in Go: a single static `reaper` binary and container image that
talks to Cassandra through the Management API, with a web UI at `http://localhost:8080/webui/`.
Everything lives in [`go/`](go/): start with [go/README.md](go/README.md) for building, running
and testing it, and [go/docs/release-notes.md](go/docs/release-notes.md) for what changed.

Have a question? Join us on [the ASF Slack](https://the-asf.slack.com/) in the #cassandra-reaper
channel. Please see the [Issues](https://github.com/thelastpickle/cassandra-reaper/issues)
section for planned development and known issues.

*Note: This repo is a fork from the original Reaper project, created by the awesome folks at Spotify.*
