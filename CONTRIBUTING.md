# Contributing

Thanks for wanting to help. Bug reports, questions and pull requests are all welcome: open an issue first for
anything bigger than a small fix, so we can agree on the shape before you write the code.

How to set up, start a libSQL server and run the tests is in [README.md](README.md#development).

## The rule: behave like sqlite3

pylibsql is a drop-in for stdlib `sqlite3`, so stdlib `sqlite3` is the specification. Every change follows from it:

- Same code, same result: return values, `description`, `rowcount`, `lastrowid`, transactions, and the exception
  class and message (`except sqlite3.IntegrityError` must keep working).
- Where a server can't do what `sqlite3` does, refuse it with `NotSupportedError` and the reason, rather than doing
  something close. Never ignore an argument or a URL parameter silently.
- Where the server behaves differently and pylibsql can't hide it, list it in the README's
  [differences](README.md#differences-from-sqlite3).

## Issues

Each issue starts with an **Impact** section (**High**, **Medium** or **Low**, who gains and how, then a rough effort
guess), then **What**, then **Done when**; the [issue template](.github/ISSUE_TEMPLATE/issue.md) starts new issues
with all three. For a bug, show the code, what happened and what stdlib `sqlite3` does with the same code.

Labels sort them: `impact: high`, `medium` or `low`, matching the Impact section, and `effort: high`, `medium` or
`low`, a rough guess: a sitting or two for low, a few days for medium, a week or more, or big unknowns, for high. High
impact with low effort goes first. A type label says what it is: `enhancement`, `bug` or `documentation`. Don't worry
about the labels in an issue you open: a maintainer sets them.

## Branches: trunk-based development

The repository follows [trunk-based development](https://trunkbaseddevelopment.com/):

- `main` is the trunk and the only long-lived branch, and it's always releasable: every commit on it passes the
  checks below.
- Work happens in small steps on short-lived branches off `main`, a day or two at most, merged into `main` through a
  pull request whose checks pass. One change per pull request; its title follows the rules for commit subjects
  (below).
- `main` is protected: every change reaches it through a pull request whose checks pass (`checks (3.12)` to
  `checks (3.15)`, one per Python version), merged with a merge commit. No force-pushes, no deleting `main`. The
  maintainer can bypass this in an emergency; GitHub logs it.
- Releases are tags on `main` (`v0.2.0`). A bug in a release is fixed on `main` and released as a new version; a
  published version is never changed.

### Branch names

A prefix, a slash, the number of the issue the branch works on, a hyphen, and a short description in kebab-case
(lowercase words joined by hyphens):

| Prefix | For | Example |
|---|---|---|
| `feature` | something new or changed for users | `feature/16-sqlalchemy` |
| `bug` | a fix | `bug/52-rowcount-after-upsert` |
| `test` | tests only | `test/17-alembic` |
| `docs` | the README and other docs | `docs/14-readme` |
| `ci` | workflows | `ci/44-github-release` |
| `chore` | no change in behavior: releases, pins, refactoring | `chore/15-release-0.1.0` |

## Commit messages

Follow [How to Write a Git Commit Message](https://cbea.ms/git-commit/). Its seven rules, in short:

1. Separate the subject from the body with a blank line.
2. Keep the subject to about 50 characters.
3. Capitalize the subject (`pylibsql` stays lowercase).
4. Don't end the subject with a period.
5. Write the subject in the imperative: "Map server errors to sqlite3 exceptions", not "Mapped" or "Maps". It should
   complete the sentence "If applied, this commit will ...".
6. Wrap the body at 72 characters.
7. Use the body to explain what changed and why, not how: the diff shows how.

A one-line commit is fine when the change explains itself. One logical change per commit.

```text
Turn foreign keys off in the SQLAlchemy dialect

The server turns them on, SQLite has them off, so Alembic's batch mode
failed on DROP TABLE of any table another one refers to.
```

## Checks

Every commit runs [pre-commit](https://pre-commit.com/) ([.pre-commit-config.yaml](.pre-commit-config.yaml)):
[gitleaks](https://github.com/gitleaks/gitleaks) on the staged changes, then `ruff check`, `ruff format` and `ty`.
Install pre-commit and gitleaks once, then `pre-commit install` in your clone.

CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs on every pull request and every push to `main`, on
Python 3.12 to 3.15, against a `libsql-server` service container. Merge only when it's green:

| What | Command |
|---|---|
| Lint | `uv run ruff check .` |
| Formatting | `uv run ruff format --check .` (`uv run ruff format .` fixes it) |
| Types | `uv run ty check` |
| Tests | `uv run pytest` (with `docker compose up -d` for the server) |
| SQLAlchemy's dialect compliance suite | `cd compliance && uv run pytest` |
| The same on the async dialect | `cd compliance && uv run pytest --dburi sqlite+aiolibsql://127.0.0.1:8080` |

Without a server the remote tests skip; in CI, `PYLIBSQL_REQUIRE_SERVER` makes them fail instead. The tools are
pinned in `pyproject.toml`, the same versions as the pre-commit hooks: bump them together.

After every push to `main` that passes, a `badges` job runs the tests once more with coverage and writes the
README's "tests" and "coverage" badges to the `badges` branch (two shields.io files, force-pushed each time). Don't
base anything on that branch.

## Tests

- `tests/unit/`: no server needed (the Hrana codec, URLs, parameters, the transport with a fake server).
- `tests/conformance/`: every test runs four times, on stdlib `sqlite3` with a file (the reference), on pylibsql with
  a file, on pylibsql with `libsql-server`, and there again through `aconnect()`, and the four must agree. A new
  `sqlite3` behavior pylibsql takes on gets a test here, through the `connect` and `db` fixtures in
  [tests/conftest.py](tests/conftest.py).
- `tests/remote/`: what only a server has: streams, limits, threads, timeouts, where it differs from `sqlite3`.
- `tests/sqlalchemy/`: the dialects and Alembic, against the server.

Each remote test starts on an empty database. Write probes and scratch scripts outside the repository: SQL like
`ATTACH 'x.db'` or `VACUUM INTO` creates files where it runs.

## Code style

- Keep the code plain and commented: say why, not what. Line length 120.
- Anything that differs from `sqlite3` says so in its docstring and in the README.
- Add a line to [CHANGELOG.md](CHANGELOG.md) for anything a user would notice, under the `Unreleased` heading at the
  top.

## Versions and releases

Versions follow [semantic versioning](https://semver.org); the version lives in `pyproject.toml`. While it's 0.x,
minor versions can also carry bigger changes.

To release:

1. Turn the changelog's `Unreleased` section into the version's (`## [0.2.0] - 2026-12-11`) and add its compare link:
   it becomes the release notes.
2. Set the version (`uv version 0.2.0`, which updates `uv.lock` too), commit (`Release 0.2.0`) and merge it into
   `main` with a pull request.
3. Tag the merged commit on `main` and push the tag:

   ```bash
   git tag -a v0.2.0 -m "pylibsql-community 0.2.0: <what's in it>" && git push origin v0.2.0
   ```

The [release workflow](.github/workflows/release.yml) then checks that the tag matches `pyproject.toml` and that the
changelog has the version, builds the sdist and the wheel, publishes them to
[PyPI](https://pypi.org/project/pylibsql-community/) with trusted publishing (no token stored anywhere), and creates
the GitHub release.

## License

Contributions are under the [MIT License](LICENSE), like the rest of the project.
