"""CLI command for diagnosing failed workflow runs."""

from metaflow._vendor import click

from ..diagnostics import (
    WorkflowNoFailure,
    WorkflowRunNotFound,
    diagnose_run,
    validate_run_id,
)
from ..exception import MetaflowException, MetaflowInvalidPathspec, MetaflowNotFound


@click.group()
def cli():
    pass


@cli.command(help="Diagnose the failure of a workflow run.")
@click.option(
    "--run-id",
    required=True,
    type=str,
    help="Workflow run ID to diagnose.",
)
@click.pass_obj
def diagnose(obj, run_id):
    """Generate a deterministic diagnostic report for a failed run."""
    try:
        run_id = validate_run_id(run_id)
    except ValueError as err:
        raise click.UsageError(str(err))

    from ..client.core import Run

    try:
        run = Run(
            "%s/%s" % (obj.flow.name, run_id),
            _namespace_check=False,
        )
        report = diagnose_run(run, run_id)
    except (KeyError, MetaflowNotFound, MetaflowInvalidPathspec):
        raise click.ClickException(
            "Workflow run '%s' was not found." % run_id
        )
    except WorkflowRunNotFound as err:
        raise click.ClickException(str(err))
    except WorkflowNoFailure as err:
        raise click.ClickException(str(err))
    except Exception as err:
        if isinstance(err, (WorkflowRunNotFound, WorkflowNoFailure)):
            raise
        raise MetaflowException(
            "Unable to diagnose workflow run '%s': %s" % (run_id, str(err))
        )

    click.echo(report.format())
