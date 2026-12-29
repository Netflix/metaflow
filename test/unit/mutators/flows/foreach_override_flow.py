"""Flow where a decorator changes the foreach through the value post_step returns.

The CASE environment variable selects the decorators on the start step.
"""

import os

from metaflow import FlowSpec, UserStepDecorator, step


class use_first(UserStepDecorator):
    def post_step(self, step_name, flow, exception=None):
        flow.first = flow.items[:1]
        return exception, {"foreach": "first"}


class use_last(UserStepDecorator):
    def post_step(self, step_name, flow, exception=None):
        flow.last = flow.items[-1:]
        return exception, {"foreach": "last"}


class use_default(UserStepDecorator):
    def post_step(self, step_name, flow, exception=None):
        return exception, {}


class log(UserStepDecorator):
    def pre_step(self, step_name, flow, inputs=None):
        print("running", step_name)


CASES = {
    "log_over_first": lambda func: log(use_first(func)),
    "last_over_first": lambda func: use_last(use_first(func)),
    "default_over_first": lambda func: use_default(use_first(func)),
}

start_decorators = CASES[os.environ["CASE"]]


class ForeachOverrideFlow(FlowSpec):

    @start_decorators
    @step
    def start(self):
        self.items = [1, 2, 3]
        self.next(self.work, foreach="items")

    @step
    def work(self):
        self.item = self.input
        self.next(self.join)

    @step
    def join(self, inputs):
        self.seen = sorted(i.item for i in inputs)
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    ForeachOverrideFlow()
