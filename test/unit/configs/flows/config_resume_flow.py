import os

from metaflow import Config, FlowSpec, environment, step


class ConfigResumeFlow(FlowSpec):
    cfg = Config("cfg", default_value={"model": "default"})

    @step
    def start(self):
        self.next(self.train)

    @environment(vars={"MODEL": cfg.model})
    @step
    def train(self):
        # The decorator is resolved when the step runs, from the configs of the run
        # being resumed, so the two values must come from the same run.
        print("RESULT config=%s decorator=%s" % (self.cfg.model, os.environ["MODEL"]))
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    ConfigResumeFlow()
