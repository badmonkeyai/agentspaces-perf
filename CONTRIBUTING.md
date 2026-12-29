# Contributing to AgentSpaces Perf

Thank you for your interest in contributing. AgentSpaces Perf is an Apache 2.0
project from Bad Monkey, Inc., and everything in this repository stays
Apache 2.0.

This repository holds the performance work for AgentSpaces: JMH
microbenchmarks for the hot paths and the multi-peer stress harnesses. Changes
to the libraries being measured (codec, crypto, spaces, peering) belong in the
[AgentSpaces core repository](https://github.com/badmonkeyai/AgentSpaces); a
benchmark that shows a regression there is a great thing to attach to a core
issue.

## Before you start

- **Questions and ideas** are welcome as [GitHub issues](https://github.com/badmonkeyai/agentspaces-perf/issues)
  or discussions. For anything protocol-shaped, read the
  [AgentSpaces specification](https://github.com/badmonkeyai/agentspaces-spec) first.
- **Security issues** must not be filed as public issues. See
  [SECURITY.md](SECURITY.md) for private reporting.
- **Code of conduct:** by participating you agree to the
  [Code of Conduct](CODE_OF_CONDUCT.md).

## Building

The build needs JDK 21 and Maven, and the AgentSpaces core libraries at the
version `agentspaces.version` names in `pom.xml`. Once they are on Maven
Central, the build needs nothing else:

```
mvn package
```

Until then, install the core into your local repository first:

```
git clone https://github.com/badmonkeyai/AgentSpaces.git agentspaces
mvn -f agentspaces/pom.xml install -DskipTests
mvn package
```

`mvn package` runs the smoke tests and writes `target/benchmarks.jar`; the
[README](README.md) shows how to run the benchmarks and the stress harnesses.

## Adding a benchmark or a harness

- A JMH benchmark goes in `ai.badmonkey.agentspaces.perf.bench`, one class per
  layer, named `<Layer>Benchmark`. Keep the class-level defaults the others
  use (3 warmup and 5 measurement iterations, 1 fork), so a full run stays
  laptop-sized; publishable numbers raise them on the command line.
- Return every result so JMH consumes it (or pass it to a `Blackhole`), build
  inputs in `@Setup`, and use `@Param` for sizes rather than one class per size.
- A stress harness goes in `ai.badmonkey.agentspaces.perf.stress`, reads its
  shape from system properties with defaults, binds `127.0.0.1` only, and
  prints a compact report (`Latencies` summarizes percentiles).
- Give a new harness a toy-scale case in `StressSmokeTest`. The smoke tests
  prove the harnesses run and report data; they do not judge the numbers.

## Developer Certificate of Origin (DCO)

Contributions require a [DCO](https://developercertificate.org/) sign-off:
every commit must carry a `Signed-off-by` line matching the commit author,
which `git commit -s` adds for you. Signing off certifies that you wrote the
change or otherwise have the right to submit it under the Apache 2.0 license.
A bot will check this on pull requests.

## Pull requests

- Keep PRs focused; separate refactoring from behavior changes.
- Every source file carries the Apache 2.0 header.
- When a change moves the numbers, say how you measured: the machine, the JDK,
  and the JMH options, with before and after.

### Opening a pull request

You can open a pull request without an issue; give the context and the reason in its description. Open an issue first
when you want to discuss an approach. Do not open a pull request from an account an autonomous bot runs, or for an
issue someone else holds. For small polish changes, file an issue or write to oss@badmonkey.ai instead.

The pull request title feeds the changelog, so keep it short and put type and file names in backticks. Name a related
issue in the description ("Fixes #123"), not in the title.

Before you open one:

- add tests that exercise the code you added or changed;
- run `mvn clean verify`, and the benchmarks or harnesses your change touches, from `target/benchmarks.jar`;
- have a person review every change, especially code a coding agent wrote.

## Commit messages

The title is short (under 50 characters where it fits), starts with an uppercase verb, and has no prefix and no issue
or pull request number. Wrap the body at about 72 characters, put `Fixes #123`, `Closes #456` or `See #123` after it,
and end with the `Signed-off-by` trailer. Put annotations in backticks so GitHub does not mention a user by mistake.
The project follows the sign-off model of [Hello DCO, Goodbye CLA](https://spring.io/blog/2025/01/06/hello-dco-goodbye-cla-simplifying-contributions-to-spring).

A good commit message:

```text
Add a gossip fan-out harness

This commit adds GossipFanoutStress, which measures how long a
write takes to reach every peer as the fan-out grows, and a
toy-scale case in StressSmokeTest.

Fixes #123
Closes #456

Signed-off-by: Firstname Lastname <username@users.noreply.github.com>
```

A bad one, with a prefix and the issue number in the title and no sign-off:

```text
perf: GH-123 add gossip fan-out harness (#456)
```

When a pull request has both an issue and a pull request number, the committer who merges it names both in the body,
as above, and keeps the number out of the title.

## Source code style

AgentSpaces Perf follows the source code style of the AgentSpaces core: the
[Spring Framework code style](https://github.com/spring-projects/spring-framework/wiki/Code-Style)
with some exceptions, and its [IntelliJ IDEA editor settings](https://github.com/spring-projects/spring-framework/blob/main/src/idea/spring-framework.xml).
The build does not run a formatter. Every source file carries the Apache 2.0
header.
