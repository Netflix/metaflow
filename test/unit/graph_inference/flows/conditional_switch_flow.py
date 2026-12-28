from metaflow import FlowSpec, step


class ConditionalSwitchFlow(FlowSpec):
    """Flow with a conditional switch where only one branch runs."""

    @step
    def start(self):
        self.size = "small"
        self.next({"small": self.fast, "big": self.slow}, condition="size")

    @step
    def fast(self):
        self.next(self.merge)

    @step
    def slow(self):
        self.next(self.merge)

    @step
    def merge(self):
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    ConditionalSwitchFlow()
