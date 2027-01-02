# Contributing to d-lmdb

Thank you for your interest in d-lmdb!

## Scope

d-lmdb is an embedded LMDB store that is replicated by d-engine (Raft).
It targets **fault tolerance, not horizontal scaling**
— LMDB stays single-writer, single-node storage; d-engine only adds
replication on top.

Contributions should stay within that scope. Features that turn this
into a general-purpose distributed database (sharding, multi-writer,
secondary indexes, etc.) are out of scope — that's a different project.

## Before You Contribute

**Feature ideas**: open an issue first and describe the real use case.
**Bug fixes**: PRs welcome directly, with a reproduction test.

## Development Workflow

```bash
# Fork the repository on GitHub first
git clone https://github.com/<your-name>/d-lmdb.git
cd d-lmdb
make test  # cargo nextest, all features
```

- Use any branch name
- Target `main` for all PRs
- You do not need to rebase when `main` moves forward. Push your changes as
  new commits. The maintainer updates the branch if needed, and only asks you
  for help with large conflicts.

### Code Quality

- `make check` (fmt + clippy + deny) must pass
- `make test` must pass
- New behavior needs tests; TDD preferred

## Pull Request Guidelines

### PR Title

Write the title like this. The scope is optional, starts with a lowercase
letter, and uses only lowercase letters, digits and hyphens:

```
<type>(<scope>): <what changed>
fix(storage): Keep the last entry after a restart
```

Types: `feat`, `fix`, `docs`, `perf`, `refactor`, `style`, `test`, `chore`,
`ci`, `revert`.

Your commits can have any message. We merge PRs from forks with a squash, and
the title becomes the first line of the commit message on `main`. If the title is
wrong, CI tells you how to fix it, or the maintainer changes it for you.

Maintainers work on branches in this repository. There, the title and every
commit need a ticket number: `fix(storage) #123: ...`.

### Before Submitting

- [ ] Feature discussed in an issue first (if applicable)
- [ ] `make check` and `make test` pass locally
- [ ] Tests added for new/changed behavior
- [ ] Docs updated if public API changed

Small, focused PRs get reviewed faster. Large PRs (> 300 lines) may be
asked to split.

## Review Process

Single-maintainer project — please be patient. Small PRs are reviewed
faster than large ones.

CI on your first PR starts after the maintainer approves it.

## License

By contributing, you agree to license your work under:

- [MIT License](LICENSE-MIT) or [Apache License 2.0](LICENSE-APACHE)
