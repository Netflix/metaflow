"""Rule-based diagnostics for failed Metaflow runs."""

from dataclasses import dataclass
from typing import Any, Iterable, List, Optional, Sequence, Tuple

from .exception import MetaflowNotFound


@dataclass
class DiagnosticReport:
    """Structured description of a failed workflow execution."""

    run_id: str
    failed_step: str
    failed_task: str
    category: str
    error_summary: str
    possible_cause: str
    recovery_suggestion: str
    upstream_dependencies: List[str]
    downstream_affected_steps: List[str]
    relevant_error_information: List[str]

    def format(self) -> str:
        """Format the report for CLI output."""
        upstream = ", ".join(self.upstream_dependencies) or "None"
        downstream = ", ".join(self.downstream_affected_steps) or "None"
        relevant = "\n".join(
            "  %s" % line for line in self.relevant_error_information
        ) or "  No relevant error information was available."

        return (
            "Workflow Diagnostic Report\n"
            "--------------------------\n"
            "Workflow Run ID: %s\n"
            "Failed step: %s\n"
            "Failed task: %s\n"
            "Failure category: %s\n"
            "Error summary: %s\n"
            "Possible cause: %s\n"
            "Suggested recovery action: %s\n"
            "Upstream dependencies: %s\n"
            "Downstream affected steps: %s\n"
            "Relevant error information:\n%s"
            % (
                self.run_id,
                self.failed_step,
                self.failed_task,
                self.category,
                self.error_summary,
                self.possible_cause,
                self.recovery_suggestion,
                upstream,
                downstream,
                relevant,
            )
        )


class WorkflowRunNotFound(Exception):
    """Raised when a requested workflow run cannot be found."""

    def __init__(self, run_id: str):
        super(WorkflowRunNotFound, self).__init__(
            "Workflow run '%s' was not found." % run_id
        )
        self.run_id = run_id


class WorkflowNoFailure(Exception):
    """Raised when a workflow run has no failed task."""

    def __init__(self, run_id: str):
        super(WorkflowNoFailure, self).__init__(
            "Workflow run '%s' completed without a failed task." % run_id
        )
        self.run_id = run_id


def validate_run_id(run_id: Any) -> str:
    """Validate and normalize a run ID."""
    value = str(run_id).strip()
    if not value:
        raise ValueError("A workflow run ID is required.")
    if not value.isdigit():
        raise ValueError("Workflow run ID must be a positive integer.")
    if int(value) <= 0:
        raise ValueError("Workflow run ID must be a positive integer.")
    return value


def classify_error(error_text: str, exception: Any = None) -> Tuple[str, str, str]:
    """Classify an error and return category, cause, and recovery suggestion."""
    type_name = ""
    if exception is not None:
        type_name = getattr(exception, "type", "") or ""
        if not type_name:
            type_name = exception.__class__.__module__ + "." + exception.__class__.__name__
            type_name = type_name.replace("builtins.", "")

    text = ("%s %s" % (type_name, error_text)).lower()

    if "memoryerror" in text or "out of memory" in text or "oom" in text:
        return (
            "Memory failure",
            "The task exhausted available memory or exceeded a memory limit.",
            "Increase available memory or reduce the task's memory requirements.",
        )
    if "filenotfounderror" in text or "no such file" in text:
        return (
            "Missing file",
            "A required file or directory could not be found.",
            "Verify the file path and confirm that the file is available.",
        )
    if (
        "timeouterror" in text
        or "timeout" in text
        or "timed out" in text
    ):
        return (
            "Execution timeout",
            "The task exceeded an execution time limit.",
            "Review execution timeout settings and task runtime requirements.",
        )
    if "permissionerror" in text or "permission denied" in text or "access denied" in text:
        return (
            "Permission failure",
            "The task lacks permission to access a file or resource.",
            "Check file and resource permissions for the execution environment.",
        )
    if (
        "connectionerror" in text
        or "connection refused" in text
        or "network" in text
        or "service unavailable" in text
    ):
        return (
            "Network connection failure",
            "A network dependency or remote service could not be reached.",
            "Check network connectivity and service availability.",
        )
    return (
        "Unknown failure",
        "The available information does not match a recognized error category.",
        "Review the complete error log.",
    )


def _exception_details(exception: Any) -> Tuple[str, str]:
    if exception is None:
        return "", ""

    type_name = getattr(exception, "type", "")
    if not type_name:
        type_name = exception.__class__.__name__

    message = getattr(exception, "exception", None)
    stacktrace = getattr(exception, "stacktrace", None)
    if message is None:
        message = str(exception)
    if not message:
        message = repr(exception)

    summary = "%s: %s" % (type_name, message) if type_name else str(message)
    return summary.strip(), str(stacktrace or "")


def _sanitize(text: str) -> str:
    """Redact common credential patterns before exposing diagnostic text."""
    import re

    patterns = (
        r"(?:authorization|api[_ -]?key|password|passwd|secret|token)\s*[:=]\s*\S+",
        r"Bearer\s+\S+",
    )
    sanitized = text
    for pattern in patterns:
        sanitized = re.sub(pattern, "[REDACTED]", sanitized, flags=re.I)
    return sanitized


def extract_error_summary(
    exception: Any, stderr: str = "", stdout: str = ""
) -> Tuple[str, str]:
    """Extract a short deterministic summary from exception metadata and logs."""
    exception_summary, stacktrace = _exception_details(exception)
    candidates = [line.strip() for line in stderr.splitlines() if line.strip()]
    selected = []
    for line in candidates:
        lowered = line.lower()
        if (
            "error" in lowered
            or "exception" in lowered
            or "traceback" in lowered
            or "memory" in lowered
            or "timeout" in lowered
            or "permission" in lowered
            or "no such file" in lowered
            or "connection" in lowered
        ):
            selected.append(_sanitize(line))
            if len(selected) == 5:
                break

    if not selected and stacktrace:
        selected = [
            _sanitize(line.strip())
            for line in stacktrace.splitlines()
            if line.strip()
        ][-5:]
    if not selected and exception_summary:
        selected = [_sanitize(exception_summary)]
    if not selected:
        return "No error details were available.", ""

    summary = selected[-1]
    if len(summary) > 300:
        summary = summary[:297] + "..."
    relevant = selected if exception_summary else selected
    return summary, "\n".join(relevant)


def find_failed_task(run: Any) -> Tuple[Any, Any]:
    """Return the first failed step and task in a run."""
    for step in run:
        for task in step:
            if (task.finished and not task.successful) or task.exception is not None:
                return step, task
    return None, None


def _recursive_step_names(
    step: Any,
    relationship: str,
    seen: Optional[set] = None,
) -> List[str]:
    if seen is None:
        seen = set()
    step_id = getattr(step, "id", None)
    if step_id in seen:
        return []
    seen.add(step_id)

    attr = "parent_steps" if relationship == "upstream" else "child_steps"
    related = getattr(step, attr, ())
    names = []
    try:
        for item in related:
            item_id = getattr(item, "id", str(item))
            if item_id not in seen:
                names.append(str(item_id))
            names.extend(
                _recursive_step_names(item, relationship, seen)
            )
    except (AttributeError, KeyError, TypeError):
        pass
    return list(dict.fromkeys(names))


def _step_status(step: Any) -> str:
    tasks = list(step)
    if not tasks:
        return "unexecuted"
    if all(getattr(task, "successful", False) for task in tasks):
        return "successful"
    if any(getattr(task, "finished", False) for task in tasks):
        return "blocked"
    return "unexecuted"


def diagnose_run(run: Any, run_id: Any) -> DiagnosticReport:
    """Generate a diagnostic report for a workflow run."""
    normalized_run_id = validate_run_id(run_id)
    if run is None:
        raise WorkflowRunNotFound(normalized_run_id)

    failed_step, failed_task = find_failed_task(run)
    if failed_step is None or failed_task is None:
        raise WorkflowNoFailure(normalized_run_id)

    exception = getattr(failed_task, "exception", None)
    try:
        stderr = getattr(failed_task, "stderr", "") or ""
    except Exception:
        stderr = ""
    try:
        stdout = getattr(failed_task, "stdout", "") or ""
    except Exception:
        stdout = ""

    error_summary, relevant_text = extract_error_summary(exception, stderr, stdout)
    category, possible_cause, suggestion = classify_error(
        "%s\n%s" % (error_summary, relevant_text),
        exception,
    )

    upstream = _recursive_step_names(failed_step, "upstream")
    downstream_names = _recursive_step_names(failed_step, "downstream")
    downstream = []
    for name in downstream_names:
        try:
            step = run[name]
            status = _step_status(step)
        except (KeyError, AttributeError, TypeError):
            status = "unexecuted"
        if status != "successful":
            downstream.append("%s (%s)" % (name, status))

    relevant_lines = [
        line.strip()
        for line in relevant_text.splitlines()
        if line.strip()
    ]
    if not relevant_lines:
        relevant_lines = ["No relevant error information was available."]

    return DiagnosticReport(
        run_id=normalized_run_id,
        failed_step=str(failed_step.id),
        failed_task=str(failed_task.id),
        category=category,
        error_summary=_sanitize(error_summary),
        possible_cause=possible_cause,
        recovery_suggestion=suggestion,
        upstream_dependencies=upstream,
        downstream_affected_steps=downstream,
        relevant_error_information=relevant_lines,
    )
