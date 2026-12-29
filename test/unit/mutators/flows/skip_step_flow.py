"""Flow whose start step does not call self.next itself.

The CASE environment variable selects the decorators on the start step. In every
case Metaflow has to call self.next on behalf of the step.
"""

import os

from metaflow import FlowSpec, UserStepDecorator, step, user_step_decorator


class skip(UserStepDecorator):
    def pre_step(self, step_name, flow, inputs=None):
        self.skip_step = True


class replace(UserStepDecorator):
    def pre_step(self, step_name, flow, inputs=None):
        # Returning True asks for the usual self.next call.
        return lambda flow, inputs=None: True


class log(UserStepDecorator):
    def pre_step(self, step_name, flow, inputs=None):
        print("running", step_name)


class swallow(UserStepDecorator):
    def post_step(self, step_name, flow, exception=None):
        return None, None


@user_step_decorator
def skip_generator(step_name, flow, inputs):
    yield {}


def log_over_skip_generator(func):
    return log(skip_generator(func))


CASES = {
    "skip": skip,
    "replace": replace,
    "log_over_skip_generator": log_over_skip_generator,
    "swallow": swallow,
}

start_decorators = CASES[os.environ["CASE"]]


class SkipStepFlow(FlowSpec):

    @start_decorators
    @step
    def start(self):
        self.body_ran = True
        raise RuntimeError("the start step always fails when its body runs")
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    SkipStepFlow()
