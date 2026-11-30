# Internal documentation

The project's internal knowledge base. The user guides are listed in [the README](../../README.md#guides);
this folder is for people who work on the gem.

| File | What it is | Read it when |
|---|---|---|
| [`STATUS.md`](STATUS.md) | The current state: release state, what is built and not built, repository layout, how to run the unit and integration tests (both compose files, CI, every environment variable), working conventions, known behaviour limits | You are new to the repository or need to run something |
| [`BACKLOG.md`](BACKLOG.md) | One register of everything open, with stable ids (`B-01`, ...): status, what is missing, evidence, what is known and not known, how to reproduce; the finished items are one line each in a "Done" table | You want to know what is open or look up an id |
| [`INVESTIGATIONS.md`](INVESTIGATIONS.md) | Records of the open investigations behind some backlog items (acks=0 loss, the shared test broker configuration, Java option names, the SASL re-authentication race), each with facts, what was not established, and how to reproduce | You pick up one of those items |
| [`PLAN.md`](PLAN.md) | The design document: decisions, research findings, architecture, consumer semantics and the async-runner integration (no status or milestone log) | You need the reasoning behind a design decision |
| [`RECOMMENDATIONS.md`](RECOMMENDATIONS.md) | The id table of the finished 0.0.1 code review (items `I-*` internal, `A-*` public API) with the status of every item | You meet an `I-` or `A-` id in code comments, tests or `docs/PERFORMANCE.md` |
| [`repro/`](repro/README.md) | Scripts that reproduce the acks=0 loss in `INVESTIGATIONS.md` (not part of the test suite) | You want to run a reproduction |

The files refer to each other by id: backlog ids (`B-nn`) are defined in `BACKLOG.md`, review ids (`I-xx`, `A-xx`) in
`RECOMMENDATIONS.md`. Finished work is removed from these files; `git log` keeps it.
