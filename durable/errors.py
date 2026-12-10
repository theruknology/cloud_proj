class DurableError(Exception):
    """Base class for errors raised by the runtime itself."""


class NonDeterminismError(DurableError):
    """The workflow code took a different path from the one in its journal."""


class StepResultError(DurableError):
    """A step returned something that cannot be saved."""


class UnknownWorkflowError(DurableError):
    """No workflow with this name is registered in this process."""


class FencedError(DurableError):
    """This worker no longer owns the workflow: another worker took it over, or it finished."""


class StepFailedError(DurableError):
    """A step raised an error and its retries ran out.

    Workflow code may catch this to take another path. It is raised the same
    way on the first run and on every replay.
    """


class StoreUnavailableError(DurableError):
    """The database cannot be reached. Says nothing about whether any workflow is at fault."""
