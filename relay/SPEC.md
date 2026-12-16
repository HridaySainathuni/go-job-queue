# Relay spec

You are building a portfolio project for an MLE candidate (me:
Hriday Sainathuni, UVA CS). Work in small PRs with tests. Every
number in a README must be reproducible by a script in /bench, with
raw results committed. Use recorded/replayed LLM responses in
tests; do not spend on paid APIs without asking me first (cap: $5
total this month).

## Project: Relay, durable execution for LLM agents

Crash-proof agent runs. Every agent step is journaled to a
Raft-replicated log, and tool side effects (send email, DB write,
charge card) happen exactly once, even if a node dies mid-run. LLM
calls are recorded so a resumed run neither re-bills tokens nor
diverges.

Builds on my existing repo:
github.com/HridaySainathuni/go-job-queue (Go, Raft across 3 nodes
via hashicorp/raft, BoltDB persistence, leases, retries with
backoff, dead-letter queue, idempotency keys, Prometheus metrics.
Load/chaos tests and design writeup are unfinished.)

Full target (for planning only; we do it over 4 weeks):

- Python SDK: @step and @tool(side_effect=True) decorators
- Go coordinator on top of go-job-queue storing the step journal;
  gRPC between SDK and cluster
- OpenTelemetry: one trace per run across restarts; Prometheus
  metrics
- Docker Compose for 3 nodes; toxiproxy for network faults; chaos
  script that kills the leader at a random step
- Demo agent: 20-step research task ending in a mock email send
- Final benchmark over 1,000 chaos runs: 0 duplicate side effects,
  100% completion, recovery p99 < 2 s, 0 LLM tokens re-spent on
  resume, step overhead < 5 ms p50

## This week only (due Wed Dec 16)

1. Finish go-job-queue's load and chaos tests:
   - Load test: sustained enqueue/dequeue throughput and p50/p99
     latency at 3 concurrency levels.
   - Chaos tests: kill the leader, kill a follower, partition one
     node (toxiproxy or iptables), restart mid-lease. For each:
     assert no job lost, no job completed twice (idempotency keys),
     and measure time to recover.
   - Put results in /bench with a script that reproduces them, plus
     a results table in the README.
2. Finish the go-job-queue design writeup (DESIGN.md):
   architecture, Raft usage, lease/retry semantics, failure modes
   tested, known limitations.
3. Write Relay's design doc (relay/DESIGN.md), no implementation
   yet:
   - Journal record format and step IDs (deterministic across
     replays)
   - How exactly-once side effects work (idempotency key per tool
     call, journal-before-execute vs execute-then-commit, what
     happens if the crash lands between the two)
   - LLM call record/replay design
   - SDK to coordinator API (gRPC service definitions)
   - The exact metrics and chaos scenarios for the final benchmark
   - Scope cut plan: if single-node resume isn't working by end of
     week 3, ship single-node Relay without Raft.

When done, open PRs and send me: a summary of the chaos test
results (pass/fail per scenario), any bugs found in the queue, and
open questions in the Relay design that need my decision.

## Process

- Read relay/SPEC.md at the start of every task instead of relying
  on chat history. Scope changes update SPEC.md in the same PR.
- One pull request per milestone. Don't leave finished work on a
  branch without a PR. Keep each PR to one milestone.
- PR description template: Milestone (name, from SPEC.md); what's
  done / what's not; tests added (file paths) and how to run them;
  bench results table plus the script that reproduces it; open
  questions that need my decision.
- Prefix every commit message with [muse].
- All work goes into the repo so reviewers can see it directly.
- Mentor feedback: every Sunday evening a review agent checks this
  repo and other active repos against the Relay plan. Fix items are
  posted on the PR that claims the milestone, or on the open issue
  titled "Mentor feedback" (label mentor-feedback). Comments start
  with "[mentor] Week of <date>". At the start of every work
  session, check open PRs and the mentor-feedback issue for new
  [mentor] comments and work those items first, top to bottom.
  When an item is finished, reply under the comment with the
  commit or PR link and how it was tested. If an item is unclear
  or blocked, say so in the reply. Leave the mentor-feedback
  issue open.
- Do not claim a milestone unless it has real tests and bench
  scripts, not just docs. Week 1 (due Dec 16): load and chaos
  tests (leader kill, follower kill, partition, restart
  mid-lease) with results in bench/ and a README table, plus
  DESIGN.md and relay/DESIGN.md.

Implementation repo decision, Dec 16 2026: Relay code lives in relay-agent-runtime; this repo stays the queue library and spec home.
