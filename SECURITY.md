# Security

## Reporting

Report suspected vulnerabilities privately to the maintainers at the ĀYŌDÈ
contact address on https://ayode.institute. Do not open a public issue for a
security defect.

## Scope

Nyala stores job payloads and executes declared handlers. The following are
deliberate properties, not defects:

- **Payloads are opaque data.** A payload can never name an executable, a shell
  or an argument list; only a registered `kind` selects a program.
- **Handlers run with the worker's privileges.** Nyala does not sandbox them. A
  deployment that executes untrusted payloads must sandbox the worker itself.
- **The store is trusted.** A party that can write the store can enqueue work;
  the store's access control is the queue's access control.
- **Nothing is encrypted by Nyala.** Payloads are stored as given; secrets do not
  belong in a payload.

## Supported versions

The latest minor release receives fixes. Pre-1.0, the contract may change in a
minor release, and any such change is recorded in CHANGELOG.md with its rule.
