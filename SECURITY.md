# Security policy

pg-saga runs steps and compensations of business processes. A vulnerability is a payload or reply
that changes an instance it does not belong to, a step run twice or a compensation skipped by
something outside the process (a crafted command, timer or reply), a table or index name that
reaches SQL as text, or a manual repair that acts on an instance it was not asked to.

## Reporting

Please report vulnerabilities privately through GitHub: the **Security** tab of this repository,
**Report a vulnerability** (a private security advisory). Do not open a public issue or pull request
for a payload that crosses instances or a step that runs twice.

A useful report says which version, which entry point (orchestrator, participant helpers, admin,
stall watch, schema), the drizzle-orm and outbox versions, the Postgres version, and the smallest
saga that shows it.

## What to expect

- An acknowledgement within 7 days.
- A fix, or an explanation of why the behaviour is intended, within 30 days of the acknowledgement;
  a limit the README documents is not a vulnerability unless the report shows the documentation is
  wrong.
- A release with a CHANGELOG entry that credits the reporter, unless they ask not to be named, and a
  published advisory once the fixed version is on npm.

## Supported versions

Only the latest release on npm gets fixes. The package is pre-1.0, so a fix may come in a minor
version that changes the API; such a version has a **Migration** section in the CHANGELOG.
