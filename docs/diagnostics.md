# Workflow diagnostics

The `diagnose` command investigates a failed Metaflow run and produces a
structured, rule-based report without changing workflow configuration.

## Usage

Run the command from a flow script:

```sh
python flow.py diagnose --run-id 12345
```

The run ID must be a positive integer and must belong to the current flow.

## Report

The report identifies:

- the workflow run ID;
- the failed step and task;
- the failure category;
- a short error summary and possible cause;
- a suggested recovery action;
- upstream step dependencies;
- downstream affected steps and whether they were successful, blocked, or unexecuted;
- relevant exception and stderr information.

## Supported categories

The initial implementation recognizes:

- `MemoryError` and out-of-memory messages;
- `FileNotFoundError` and missing-file messages;
- `TimeoutError` and timeout messages;
- `PermissionError` and permission-denied messages;
- `ConnectionError`, network errors, connection refusal, and service unavailability;
- unknown exceptions.

Common credential fields and bearer tokens are redacted in the displayed report.

## Limitations

Diagnosis uses deterministic rules and existing task metadata and logs. It does
not use AI services, modify workflow configuration, or replace the complete
error log. Classification may be limited when a task has no exception metadata
or no available stderr log.
