class DependencyUnavailable(Exception):
    """A service this process depends on does not answer; the API turns it into 503."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.name = name
